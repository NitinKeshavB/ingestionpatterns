#!/usr/bin/env python
import base64
import binascii
import os
import re
import shutil
import subprocess
import tempfile
import time
from contextlib import contextmanager


@contextmanager
def encrypt_process(pgp_public_key_hdfs_path, fs_url=None, stderr=None):
    """Start gpg as a stream encryptor using a PGP public key stored on HDFS.

    Yields a Popen: write plaintext to .stdin, close it, read ciphertext from
    .stdout. Nothing touches disk. The caller must drain stdout and check
    returncode. stderr must be a file (not a PIPE) so gpg can never block on it.
    """
    gpg_home  = _make_gpg_home()
    key_local = _fetch_key_from_hdfs(pgp_public_key_hdfs_path, fs_url)
    try:
        _assert_valid_pgp_key(key_local, pgp_public_key_hdfs_path)
        proc = subprocess.Popen(
            ['gpg', '--homedir', gpg_home,
             '--batch', '--yes', '--trust-model', 'always',
             '--encrypt', '--recipient-file', key_local],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr
        )
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait()
            for pipe in (proc.stdin, proc.stdout):
                if pipe is not None:
                    try:
                        pipe.close()
                    except (OSError, ValueError):
                        pass
    finally:
        os.unlink(key_local)
        shutil.rmtree(gpg_home, ignore_errors=True)


def decrypt_file(input_path, output_path, pgp_private_key_hdfs_path, passphrase=None, fs_url=None):
    """Decrypt input_path → output_path using a PGP private key stored on HDFS."""
    gpg_home  = _make_gpg_home()
    key_local = _fetch_key_from_hdfs(pgp_private_key_hdfs_path, fs_url)
    try:
        _assert_valid_pgp_key(key_local, pgp_private_key_hdfs_path)
        imp = subprocess.Popen(
            ['gpg', '--homedir', gpg_home, '--batch', '--import', key_local],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        _, imp_stderr = imp.communicate()
        if imp.returncode != 0:
            raise RuntimeError("gpg import failed for key {}: {}".format(
                pgp_private_key_hdfs_path, imp_stderr.decode('utf-8', errors='replace')))

        cmd = ['gpg', '--homedir', gpg_home, '--batch', '--yes',
               '--decrypt', '--output', output_path]
        if passphrase:
            cmd += ['--pinentry-mode', 'loopback', '--passphrase-fd', '0']
        cmd.append(input_path)

        proc = subprocess.Popen(
            cmd, stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        stdin_data = (passphrase + '\n').encode() if passphrase else None
        _, stderr = proc.communicate(input=stdin_data)
        if proc.returncode != 0:
            raise RuntimeError("gpg decrypt failed for {}: {}".format(
                input_path, stderr.decode('utf-8', errors='replace')))
    finally:
        os.unlink(key_local)
        shutil.rmtree(gpg_home, ignore_errors=True)


_ARMOR_MARKERS   = (b'-----BEGIN PGP PUBLIC KEY BLOCK-----', b'-----BEGIN PGP PRIVATE KEY BLOCK-----')
_MESSAGE_MARKERS = (b'-----BEGIN PGP MESSAGE-----',)


def _looks_like_openpgp(data, markers):
    """True if data opens an OpenPGP stream — either one of the ASCII-armor
    markers, or a binary packet (high bit set on the leading tag byte)."""
    head = data[:4096]
    is_armored = any(marker in head for marker in markers)
    is_binary_packet = bool(head) and (head[0] & 0x80)
    return is_armored or is_binary_packet


def _looks_like_pgp_key(data):
    return _looks_like_openpgp(data, _ARMOR_MARKERS)


def looks_like_pgp_payload(path):
    """True if path holds OpenPGP ciphertext (armored message or binary packets).

    Lets callers tell real ciphertext apart from a plaintext file that merely
    carries a .pgp/.gpg name — for the latter gpg reports only an opaque
    'no valid OpenPGP data found', indistinguishable in the logs from a bad key.
    """
    with open(path, 'rb') as f:
        return bool(_looks_like_openpgp(f.read(4096), _MESSAGE_MARKERS))


def _unwrap_base64_in_place(path, markers):
    """Strip a base64 layer wrapped around OpenPGP data, if there is one.

    Some partners (e.g. Allianz) deliver the entire armored file base64-encoded
    on top of the armor itself. Rewrites path only when the decoded bytes really
    are OpenPGP data, so a genuine binary payload is never mangled.
    Returns True when it unwrapped.
    """
    with open(path, 'rb') as f:
        raw = f.read()
    if _looks_like_openpgp(raw, markers):
        return False
    try:
        decoded = base64.b64decode(re.sub(rb'\s+', b'', raw), validate=True)
    except (binascii.Error, ValueError):
        return False
    if not _looks_like_openpgp(decoded, markers):
        return False
    with open(path, 'wb') as f:
        f.write(decoded)
    return True


def _unwrap_base64_key(key_local):
    return _unwrap_base64_in_place(key_local, _ARMOR_MARKERS)


def unwrap_base64_payload(path):
    """Ciphertext counterpart of _unwrap_base64_key — see _unwrap_base64_in_place."""
    return _unwrap_base64_in_place(path, _MESSAGE_MARKERS)


def _assert_valid_pgp_key(key_local, hdfs_path):
    """Fail fast with a clear error if the fetched key isn't OpenPGP data.

    Without this, gpg surfaces an opaque 'Unknown system error' when handed
    a corrupt/unarmored key file, which is hard to trace back to the HDFS path.
    """
    _unwrap_base64_key(key_local)
    with open(key_local, 'rb') as f:
        head = f.read(4096)
    size = os.path.getsize(key_local)
    if not _looks_like_pgp_key(head):
        raise RuntimeError(
            "Fetched PGP key from {} does not look like valid OpenPGP key data "
            "({} bytes) — check the key file on HDFS".format(hdfs_path, size))


def _make_gpg_home():
    base = '/tmp' if os.path.isdir('/tmp') and os.access('/tmp', os.W_OK) else None
    home = tempfile.mkdtemp(prefix="aif_gpg_{}_".format(int(time.time() * 1e6)), dir=base)
    os.chmod(home, 0o700)
    return home


def _fetch_key_from_hdfs(hdfs_path, fs_url=None):
    local = tempfile.NamedTemporaryFile(suffix='.asc', delete=False)
    local.close()
    cmd = ['hdfs', 'dfs']
    if fs_url:
        cmd += ['-fs', fs_url]
    cmd += ['-get', '-f', hdfs_path, local.name]
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    _, stderr = proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError("Cannot fetch PGP key from {}: {}".format(
            hdfs_path, stderr.decode('utf-8', errors='replace')))
    return local.name
