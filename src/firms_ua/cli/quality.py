"""
`firms-ua quality-report`: the pipeline-quality report (objectives, completeness, timeliness) as Markdown.
"""

import argparse
import logging
from datetime import date
from pathlib import Path

from firms_ua.common.settings import Settings
from firms_ua.datacatalog.serving import PipelineQuality
from firms_ua.quality.report import render
from firms_ua.storage.factory import open_storage

LOG = logging.getLogger(__name__)


def register(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """
    Add the command to the parser.
    """
    parser = sub.add_parser("quality-report", help="pipeline-quality report from serving.pipeline_quality (read-only)")
    parser.add_argument("--first", type=date.fromisoformat, required=True, help="first day, YYYY-MM-DD")
    parser.add_argument("--last", type=date.fromisoformat, required=True, help="last day, YYYY-MM-DD")
    parser.add_argument("--out", type=Path, required=True, help="Markdown file to write, e.g. docs/quality/2026-12.md")
    parser.set_defaults(run=run)


def run(args: argparse.Namespace, settings: Settings) -> int:
    """
    Read the quality rows of the period and write the report.
    """
    serving = open_storage(settings.storage_root, "serving", settings.gcp_project)
    rows = PipelineQuality.scan_dataset(serving).collect()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(render(rows, args.first, args.last), encoding="utf-8")
    LOG.info("wrote %s", args.out)
    return 0
