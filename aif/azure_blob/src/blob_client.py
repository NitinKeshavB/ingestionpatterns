#!/usr/bin/env python
import base64
import os
import tempfile


class AzureBlobClient(object):

    def __init__(self, sc, account_name, tenant_id, client_id,
                 jceks_path, alias_client_secret, datahub_url=None,
                 sync_copy_max_mb=None, async_copy_poll_seconds=None,
                 async_copy_timeout_mins=None, max_stream_blocks=None):
        client_secret = _load_jceks_credential(sc, jceks_path, alias_client_secret, datahub_url)
        self._client  = sc._jvm.com.allianz.idp.AzureBlobClient(
            account_name, tenant_id, client_id, client_secret
        )
        self._sync_copy_max_mb = sync_copy_max_mb
        self._async_copy_poll_seconds = async_copy_poll_seconds
        self._async_copy_timeout_mins = async_copy_timeout_mins
        self._max_stream_blocks = max_stream_blocks
        self._jvm = sc._jvm
        self._account_name = account_name
        self._credential = sc._jvm.com.azure.identity.ClientSecretCredentialBuilder() \
            .tenantId(tenant_id).clientId(client_id).clientSecret(client_secret).build()
        self._service = None

    def list_blobs(self, container, prefix=""):
        java_list = self._client.listBlobs(container, prefix)
        if java_list is None:
            return []
        return [java_list.get(i) for i in range(java_list.size())]

    def download(self, container, blob_name, local_path):
        parent = os.path.dirname(local_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._client.downloadBlob(container, blob_name, local_path)

    def upload(self, container, blob_name, local_path, overwrite=True):
        self._client.uploadBlob(container, blob_name, local_path, overwrite)

    def upload_stream(self, container, blob_name, chunks, overwrite=True, before_commit=None):
        """Stream an iterable of byte chunks into a block blob; returns bytes uploaded.

        Each chunk is staged as one block; the blob only appears at commitBlockList,
        so a failed stream leaves no partial blob (uncommitted blocks are discarded
        by Azure). before_commit, if given, runs once the chunks are exhausted and
        may raise to abort the commit. Memory use is one chunk; no local disk is used.
        """
        block_blob = self._service_client().getBlobContainerClient(container) \
            .getBlobClient(blob_name).getBlockBlobClient()
        block_ids = self._jvm.java.util.ArrayList()
        total = 0
        for index, chunk in enumerate(chunks):
            if index >= self._max_stream_blocks:
                raise RuntimeError("Stream exceeds {} blocks for {} -- increase stream_block_mb".format(
                    self._max_stream_blocks, blob_name))
            block_id = base64.b64encode("{:08d}".format(index).encode('ascii')).decode('ascii')
            block_blob.stageBlock(block_id, self._jvm.java.io.ByteArrayInputStream(chunk), len(chunk))
            block_ids.add(block_id)
            total += len(chunk)
        if before_commit is not None:
            before_commit()
        block_blob.commitBlockList(block_ids, overwrite)
        return total

    def delete(self, container, blob_name):
        self._client.deleteBlob(container, blob_name)

    def copy(self, container, src_blob, dst_blob):
        container_client = self._service_client().getBlobContainerClient(container)
        src_client = container_client.getBlobClient(src_blob)
        if src_client.getProperties().getBlobSize() <= self._sync_copy_max_mb * 1024 * 1024:
            self._client.copyBlob(container, src_blob, dst_blob)
            return
        self._async_copy(src_client, container_client.getBlobClient(dst_blob), src_blob, dst_blob)

    def _async_copy(self, src_client, dst_client, src_blob, dst_blob):
        duration = self._jvm.java.time.Duration
        poller = dst_client.beginCopy(src_client.getBlobUrl(), duration.ofSeconds(self._async_copy_poll_seconds))
        response = poller.waitForCompletion(duration.ofMinutes(self._async_copy_timeout_mins))
        copy_info = response.getValue() if response is not None else None
        copy_status = str(copy_info.getCopyStatus()).lower() if copy_info is not None else 'unknown'
        if copy_status != 'success':
            raise RuntimeError("Async copy {} -> {} did not succeed (status={})".format(
                src_blob, dst_blob, copy_status))

    def _service_client(self):
        if self._service is None:
            self._service = self._jvm.com.azure.storage.blob.BlobServiceClientBuilder() \
                .endpoint("https://{}.blob.core.windows.net".format(self._account_name)) \
                .credential(self._credential).buildClient()
        return self._service

    def exists(self, container, blob_name):
        return bool(self._client.blobExists(container, blob_name))

    def create_file(self, container, blob_name, content=""):
        tmp = tempfile.NamedTemporaryFile(mode='w', suffix='.tmp', delete=False)
        try:
            tmp.write(content)
            tmp.close()
            self.upload(container, blob_name, tmp.name, overwrite=True)
        finally:
            os.unlink(tmp.name)


def _load_jceks_credential(sc, jceks_path, alias, datahub_url=None):
    conf = sc._jvm.org.apache.hadoop.conf.Configuration(sc._jsc.hadoopConfiguration())
    if datahub_url:
        conf.set('fs.defaultFS', datahub_url)
        scheme = datahub_url.split('://', 1)[0]
        if jceks_path.startswith('jceks://'):
            rest = jceks_path[len('jceks://'):]
            path_part = rest.split('/', 1)[1] if '/' in rest else ''
            jceks_path = 'jceks://{}/{}'.format(scheme, path_part)
    conf.set("hadoop.security.credential.provider.path", jceks_path)
    char_array = conf.getPassword(alias)
    if char_array is None:
        raise RuntimeError("Alias '{}' not found in {}".format(alias, jceks_path))
    return "".join([str(c) for c in char_array])
