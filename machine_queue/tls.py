import datetime
import ipaddress
import socket
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID
from .config import DATA


def setup(host, renew=False):
    target = DATA / "tls"
    target.mkdir(exist_ok=True)
    if (target / "ca.key").exists() and not renew:
        raise ValueError("TLS already configured; preserve the CA used by paired devices")
    now = datetime.datetime.now(datetime.timezone.utc)
    key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "WORKER-GPU Machine Queue Local CA")])
    ca = (x509.CertificateBuilder().subject_name(subject).issuer_name(subject).public_key(key.public_key())
          .serial_number(x509.random_serial_number()).not_valid_before(now-datetime.timedelta(minutes=5))
          .not_valid_after(now+datetime.timedelta(days=3650)).add_extension(x509.BasicConstraints(ca=True,path_length=0),critical=True)
          .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()),critical=False)
          .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(key.public_key()),critical=False)
          .add_extension(x509.KeyUsage(digital_signature=True, content_commitment=False, key_encipherment=False, data_encipherment=False, key_agreement=False, key_cert_sign=True, crl_sign=True, encipher_only=False, decipher_only=False),critical=True)
          .sign(key,hashes.SHA256()))
    if renew:
        key = serialization.load_pem_private_key((target / "ca.key").read_bytes(), password=None)
        ca = x509.load_pem_x509_certificate((target / "ca.crt").read_bytes())
        subject = ca.subject
    leafkey = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    names = [x509.DNSName("localhost"), x509.DNSName(socket.gethostname().lower()), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
    try:
        names.append(x509.IPAddress(ipaddress.ip_address(host)))
    except ValueError:
        names.append(x509.DNSName(host))
    leaf = (x509.CertificateBuilder().subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME,host)]))
            .issuer_name(subject).public_key(leafkey.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now-datetime.timedelta(minutes=5)).not_valid_after(now+datetime.timedelta(days=365))
            .add_extension(x509.SubjectAlternativeName(names),critical=False)
            .add_extension(x509.BasicConstraints(ca=False,path_length=None),critical=True)
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(leafkey.public_key()),critical=False)
            .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(key.public_key()),critical=False)
            .add_extension(x509.KeyUsage(digital_signature=True, content_commitment=False, key_encipherment=True, data_encipherment=False, key_agreement=False, key_cert_sign=False, crl_sign=False, encipher_only=False, decipher_only=False),critical=True)
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]),critical=False).sign(key,hashes.SHA256()))
    for name,k in ([("server.key",leafkey)] if renew else [("ca.key",key),("server.key",leafkey)]):
        (target/name).write_bytes(k.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()))
    if not renew:
        (target/"ca.crt").write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    (target/"server.crt").write_bytes(leaf.public_bytes(serialization.Encoding.PEM))
    return ca.fingerprint(hashes.SHA256()).hex(":")
