import asyncio
from uuid import uuid1
from zipfile import ZipFile

import pytest
from botocore.stub import ANY, Stubber

from pytools.utils import S3Handler


@pytest.fixture()
def zips(tmp_path_factory):
    path_to_zips = tmp_path_factory.mktemp("zips")
    zip_files = []
    for i in range(10):
        file = path_to_zips / f"batch_{uuid1()}_{i}.zip"
        with ZipFile(file, "w") as zf:
            zf.writestr("some_file.csv", data=b'Some data for the zip file')
        zip_files.append(file)
    return zip_files

@pytest.fixture()
def handler(zips):
    bucket = "some_s3_bucket"
    prefix = "some_prefix"
    metadata = {"some_key": "some_value"}
    region = "us-east-1"
    return S3Handler(bucket=bucket, prefix=prefix, region=region, metadata=metadata, zips=zips)

@pytest.mark.asyncio
async def test_handler(handler, zips):

    #handler.upload_batches()
    async with handler.session.create_client(
        "s3",
        handler.region,
    ) as client:
        with Stubber(client) as stubber:
            for zip_ in zips:
                params = {  "Body": ANY,
                            "Bucket": handler.bucket,
                            "Key": f"{handler.prefix}/{zip_.name}",
                            "Metadata": handler.metadata}

                stubber.add_response("put_object", {}, params)
            handler.client = client
            results = await asyncio.gather(*[handler.upload_zipped_file(zip_file)
                for zip_file in zips
            ])
            assert all(results)
