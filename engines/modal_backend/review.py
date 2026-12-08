"""Publish verified benchmark clips into an existing project's review folder."""
import argparse
import html
import json
import shutil
import time
from pathlib import Path
from .core import atomic_json, digest


def publish(runs, output):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    previous = output/'publication.json'
    prior = {e['job_id']:e for e in json.loads(previous.read_text()).get('entries', [])} if previous.exists() else {}
    cards, entries = [], []
    for run in map(Path, runs):
        submission = json.loads((run/'submission.json').read_text())
        title = html.escape(submission['label'])
        result_path = run/'result.json'
        if not result_path.exists():
            cards.append(f'<section><h2>{title}</h2><p>Awaiting verified output.</p></section>')
            continue
        result = json.loads(result_path.read_text())
        if result['state'] != 'succeeded':
            cards.append(f'<section><h2>{title}</h2><p>{html.escape(result["state"])} — no verified video.</p></section>')
            continue
        recipe = result['result']['recipe']
        clips = list(run.glob('*.mp4'))
        if len(clips) != 1:
            raise ValueError('exactly one collected benchmark video required')
        source = clips[0]
        artifacts = result['result']['artifacts']
        if not any(a.get('blob') == 'sha256:'+digest(source) for a in artifacts):
            raise ValueError('collected video hash changed')
        name = result['id'].split(':')[-1]+'.mp4'
        shutil.copyfile(source, output/name)
        seconds = recipe.get('gen_seconds')
        timing = f'Comfy execution: {seconds:.1f}s.' if seconds is not None else 'Execution timing unavailable.'
        cards.append(f'<section><h2>{title}</h2><video controls playsinline preload="metadata" src="{name}"></video><p>{timing}</p></section>')
        entries.append({'job_id':result['id'],'video':name,'sha256':digest(source),
                        'local_submit':submission['local_submit']})
    page = '''<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Modal scene comparison</title><style>body{background:#181a1d;color:#eee;font:17px/1.5 system-ui;margin:0 auto;padding:24px;max-width:1250px}h1{font-size:32px;line-height:1.2}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,340px),1fr));gap:24px}section{background:#25282c;border:1px solid #444;border-radius:12px;padding:20px}h2{font-size:21px;margin-top:0}video{width:100%;background:#111;border-radius:6px}footer{margin-top:24px;color:#abb1b9}</style><h1>Is Modal useful for this scene?</h1><p>Compare identity, motion, dialogue, and synchronization using the existing review process. A successful decode does not establish equal visual quality.</p><p>H3 Ref2VA · 864 × 480 · 158 frames at 24 fps · seed 11 · 20 steps · res_multistep/simple · unchanged model precision.</p><div class="grid">'''+''.join(cards)+'''</div><footer>Individual samples, not p95 estimates. Local pre-run residency was unknown. Failed packaging attempts produced no video. Publication timing includes operator/testing delays.</footer></html>'''
    (output/'index.html').write_text(page)
    published = time.time()
    for entry in entries:
        old = prior.get(entry['job_id'], {})
        entry['review_ready'] = old.get('review_ready', published) if old.get('sha256') == entry['sha256'] else published
    atomic_json(output/'publication.json', {'published_at':published,'entries':entries})
    print(json.dumps({'page':str(output/'index.html'),'videos':len(entries),'published_at':published}),flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('runs',nargs='+');p.add_argument('--output',required=True)
    a=p.parse_args();publish(a.runs,a.output)


if __name__=='__main__': main()
