import json
import logging
import os
import subprocess
from datetime import datetime as dt
from pathlib import Path
from typing import List

import click
import requests
from pyoxigraph import NamedNode, RdfFormat, Store, parse, serialize
from pythonjsonlogger.json import JsonFormatter
from requests import HTTPError
from yaml import Loader, load

from pytools.fcrepo_to_bulkrax import FedoraGraph
from pytools.graph_part import GraphPart
from pytools.s3_ocfl import S3OcflRepo
from pytools.utils import S3Handler
from pytools.verify_migration import Fedora6Graph, MigrationDiff

logging.basicConfig()
logging.getLogger().setLevel(logging.INFO)


def delete_object(session, uri):
    try:
        r = session.delete(uri)
        if r.status_code != 204:
            r.raise_for_status()
    except HTTPError:
        logging.error(f"Error deleting {uri}: {r.text}")


@click.group()
def main():
    pass


@main.command()
@click.option(
    "--remote-path", help="Path to OCFL root directory on the remove, to sync FROM."
)
@click.option(
    "--local-path", default="./", help="Path on the local machine, to sync TO "
)
@click.option("--rsync", default="rsync", help="Local path to rsync command.")
def rsync_ocfl(remote_path, local_path, rsync):
    # -rvzWP -f'+ *.nt' -f'+ */'   -f'- *'   --dry-run  aws-gwss-migrate:/data/ocfl-root ./data
    # filter for all .nt files, all directories, exclude all binaries
    command = [
        rsync,
        "-rvzWP",
        "-f",
        "+ *.nt",
        "-f",
        "+ */",
        "-f",
        "- *",
        #        "--dry-run",
        remote_path,
        local_path,
    ]
    completed = subprocess.run(command, capture_output=True, text=True)
    if completed.returncode == 0:
        print("Rsync completed successfully.")


@main.command()
@click.option("--ttl", help="Path to TTL file to modify.")
def remove_audits(ttl):
    logging.info("Removing all child notes except rest/prod")
    g = parse(path=ttl)
    # Derive prefixes from original TTL file
    with open(ttl) as f:
        rdf = f.read()
    prefixes = [r for r in rdf.split("\n") if r.startswith("@prefix")]
    prefix_dict = {}
    for prefix in prefixes:
        p = prefix.split()
        prefix_dict[p[1][:-1]] = p[2][1:-1]
    # Remove every child except the prod object
    keep = [
        node
        for node in g
        if not (
            node.predicate == NamedNode("http://www.w3.org/ns/ldp#contains")
            and node.object != NamedNode("http://localhost:8984/rest/prod")
        )
    ]
    # Save modified graph
    serialize(input=keep, output=ttl, format=RdfFormat.TURTLE, prefixes=prefix_dict)


@main.command()
@click.option("--root", help="Root path to repository files.")
@click.option("--output", help="Path for saving RDF store.")
def parse_graph(root: str, output: str):
    g = GraphPart([root], output)
    g.walk()
    logging.info("Saving graph.")


@main.command()
@click.option(
    "--objects",
    help="Path to text file containing list of objects to remove, one URI per line.",
)
def remove_orphans(objects):
    with open(objects) as f:
        uris = [r.strip() for r in f]
    session = requests.Session()
    for uri in uris:
        if uri:
            # Replace the localhost with the base URI of the host network
            uri = uri.replace("localhost", "127.0.0.1")
            logging.info(f"Deleting object {uri}")
            delete_object(session, uri)


@main.command()
@click.option(
    "--config",
    default="./fcrepo_to_bulkrax.yml",
    help="Path to config file (YAML) containing options for fcrepo_to_bulkrax tool.",
)
@click.option(
    "--admin-set",
    default="",
    help="Title of admin set (to override value in YAML file)",
)
@click.option("--dry-run", is_flag=True)
@click.option("--stage", is_flag=True)
def extract_to_bulkrax(config, admin_set, dry_run, stage):
    staging_options = {}
    with open(config) as f:
        yaml_opts = load(f, Loader=Loader)
        options = yaml_opts.get("migration")
        if stage:
            staging_options = yaml_opts.get("staging")
    if admin_set:
        options["admin_set"] = admin_set
    options["dry_run"] = dry_run
    if dry_run:
        logger = logging.getLogger()
        logger.setLevel(logging.DEBUG)
        handler = logging.FileHandler(
            f"{options['output_path']}/{dt.now().timestamp()}.dry_run.log", mode="w"
        )
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
    logging.info("Preparing Bulkrax imports from Fedora repository.")
    graph = FedoraGraph(**options)
    zipped_files = graph.prepare_imports()
    if not dry_run and stage:
        try:
            metadata = {
                "user_for_deposit": staging_options["user_for_deposit"],
                "admin_set": staging_options.get("target_admin_set", "")
            }
        except KeyError:
            logging.error("Required to set user_for_deposit when staging files for import on S3.")
            raise
        try:
            handler = S3Handler(zips=zipped_files,
                            bucket=staging_options["s3_bucket"],
                            region=staging_options["region"],
                            prefix=staging_options.get("prefix"),
                            metadata=metadata
            )
        except KeyError:
            logging.error("Missing value for staging in configuration file.")
            raise
        logging.info("Staging import files to S3.")
        handler.upload_batches()



@main.command()
@click.option(
    "--inventory",
    required=True,
    help="S3 key to inventory for OCFL repo",
)
@click.option(
    "--config",
    default="./fcrepo_to_bulkrax.yml",
    help="Path to config file (YAML) containing options for fcrepo_to_bulkrax tool.",
)
def verify_migration(config):
    with open(config) as f:
        options = load(f, Loader=Loader)
    v_config = options["verification"]
    logging.info("Retrieving metadata definitions for Hyrax 5 repository.")
    metadata_dir = Fedora6Graph.retrieve_metadata_maps(v_config["metadata_map"])
    h5_repo = Fedora6Graph(metadata_dir)
    logging.info(
        "Retrieving OCFL inventory and metadata to reconstruct Hyrax 5 RDF graph."
    )
    s3_ocfl = S3OcflRepo(
        region=v_config["region"],
        bucket=v_config["bucket"],
        path_to_ocfl=v_config["path_to_ocfl"],
    )
    s3_ocfl.prepare_repo(v_config["s3_inventory_key"], v_config["download_path"])
    h5_store = Store(s3_ocfl.path_to_graph)
    logging.info("Constructing Hyrax 3 graph")
    h3_repo = FedoraGraph(
        **options["migration"],
    )
    logging.info("Preparing diff between Hyrax 3 and Hyrax 5 graphs")
    m_diff = MigrationDiff(
        f4_repo=h3_repo,
        f6_repo=h5_repo,
        f6_store=h5_store,
        out_path=options["migration"]["output_path"],
    )
    m_diff.diff_works().diff_file_sets().check_derivatives().compare_checksums(
        h5_checksums=s3_ocfl.checksums,
        originals=s3_ocfl.originals,
        path_to_ocfl_root=v_config["path_to_ocfl"],
        path_to_zips=v_config["path_to_zips"],
    )
    report_name = (
        Path(options["migration"]["output_path"])
        / f"migration-diff-log-{dt.now().strftime('%Y-%m-%d-%H-%M')}.json"
    )
    logging.info(f"Saving report as {report_name}.")
    with open(
        report_name,
        "w",
    ) as f:
        json.dump(m_diff.diff_log.log, f)


if __name__ == "__main__":
    main()
