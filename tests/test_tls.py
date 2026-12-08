from cryptography import x509
from machine_queue import tls


def test_hostname_renewal_preserves_trusted_ca(tmp_path, monkeypatch):
    monkeypatch.setattr(tls, "DATA", tmp_path)
    fingerprint = tls.setup("192.0.2.10")
    ca = (tmp_path / "tls/ca.crt").read_bytes()
    key = (tmp_path / "tls/ca.key").read_bytes()
    assert tls.setup("worker-gpu.example.internal", renew=True) == fingerprint
    assert (tmp_path / "tls/ca.crt").read_bytes() == ca
    assert (tmp_path / "tls/ca.key").read_bytes() == key
    leaf = x509.load_pem_x509_certificate((tmp_path / "tls/server.crt").read_bytes())
    names = leaf.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    assert "worker-gpu.example.internal" in names.get_values_for_type(x509.DNSName)
    leaf.verify_directly_issued_by(x509.load_pem_x509_certificate(ca))
