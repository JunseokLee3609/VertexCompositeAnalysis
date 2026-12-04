#!/usr/bin/env python3
"""Submit the six official D* MC samples using the existing PAT6 CRAB config."""

import argparse
import json
import multiprocessing
import os
from pathlib import Path
import runpy
import subprocess

BASE_CONFIG = Path(__file__).resolve().with_name("crabConfig_officialPromptDStar_PAT6.py")
REPOSITORY = BASE_CONFIG.parents[4]
PROCESSING = "HINPbPbSpring23MiniAOD-132X_mcRun3_2023_realistic_HI_v9-v2"
SAMPLES = {
    "OfficialPromptPthat2Pt4": ("prompt", 2, 4),
    "OfficialPromptPthat5Pt10": ("prompt", 5, 10),
    "OfficialPromptPthat10Pt20": ("prompt", 10, 20),
    "OfficialNonpromptPthat2Pt4": ("nonprompt", 2, 4),
    "OfficialNonpromptPthat5Pt10": ("nonprompt", 5, 10),
    "OfficialNonpromptPthat10Pt20": ("nonprompt", 10, 20),
}


def sample_config(sample, args):
    config = runpy.run_path(str(BASE_CONFIG))["config"]
    component, pthat, pt = SAMPLES[sample]
    primary = (
        f"{component}DStarToD0PiToKPiPi_pThat-{pthat}_pT-{pt}"
        "_TuneCP5_5p36TeV_pythia8-evtgen"
    )
    request = f"{args.campaign}_{sample}"
    config.General.requestName = request
    config.General.workArea = str(args.work_area / "crab_projects")
    config.JobType.psetName = str(
        (BASE_CONFIG.parent / config.JobType.psetName).resolve()
    )
    config.Data.inputDataset = f"/{primary}/{PROCESSING}/MINIAODSIM"
    config.Data.outputDatasetTag = request
    config.Data.outLFNDirBase = f"{args.out_lfn_base.rstrip('/')}/{sample}"
    if args.storage_site:
        config.Site.storageSite = args.storage_site
    return config


def describe(sample, config):
    return {
        "sample": sample,
        "request_name": config.General.requestName,
        "dataset": config.Data.inputDataset,
        "input_dbs": config.Data.inputDBS,
        "pset": config.JobType.psetName,
        "py_cfg_params": list(getattr(config.JobType, "pyCfgParams", [])),
        "splitting": config.Data.splitting,
        "units_per_job": config.Data.unitsPerJob,
        "total_units": config.Data.totalUnits,
        "num_cores": config.JobType.numCores,
        "max_memory_mb": config.JobType.maxMemoryMB,
        "max_runtime_min": config.JobType.maxJobRuntimeMin,
        "storage_site": config.Site.storageSite,
        "out_lfn_dir_base": config.Data.outLFNDirBase,
        "project_dir": str(
            Path(config.General.workArea) / f"crab_{config.General.requestName}"
        ),
    }


def submit_sample(sample, args, source_commit):
    # Keep CRAB's initial crab.log on EOS, before it creates the project log.
    os.chdir(args.work_area)
    from CRABAPI.RawCommand import crabCommand

    config = sample_config(sample, args)
    receipt = describe(sample, config)
    receipt["source_commit"] = source_commit
    receipt_path = args.work_area / f"submission_{sample}.json"
    try:
        # An explicit CRAB --proxy option skips MyProxy delegation.
        os.environ["X509_USER_PROXY"] = args.proxy
        result = crabCommand("submit", config=config)
        receipt["result"] = {
            key: result.get(key)
            for key in ("commandStatus", "requestname", "uniquerequestname")
        }
        if result.get("commandStatus") != "SUCCESS":
            raise RuntimeError("CRAB did not return SUCCESS; inspect the project log.")
    except Exception as error:
        receipt["error"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        receipt_path.write_text(json.dumps(receipt, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", required=True)
    parser.add_argument("--work-area", required=True, type=Path)
    parser.add_argument("--out-lfn-base")
    parser.add_argument("--storage-site")
    parser.add_argument("--proxy", default=os.environ.get("X509_USER_PROXY"))
    parser.add_argument("--sample", action="append", choices=SAMPLES)
    parser.add_argument("--submit", action="store_true", help="Submit; otherwise print the plan.")
    args = parser.parse_args()
    args.work_area = args.work_area.resolve()
    if not str(args.work_area).startswith("/eos/"):
        parser.error("--work-area must be an absolute EOS directory.")
    if not args.out_lfn_base:
        args.out_lfn_base = f"/store/user/junseok/DStarMC/{args.campaign}"
    samples = args.sample or list(SAMPLES)
    source_commit = subprocess.check_output(
        ["git", "-C", str(REPOSITORY), "rev-parse", "HEAD"], text=True
    ).strip()
    branch = subprocess.check_output(
        ["git", "-C", str(REPOSITORY), "branch", "--show-current"], text=True
    ).strip()
    plan = {
        "source_commit": source_commit,
        "branch": branch,
        "cmssw_version": os.environ.get("CMSSW_VERSION"),
        "scram_arch": os.environ.get("SCRAM_ARCH"),
        "base_config": str(BASE_CONFIG),
        "samples": [describe(sample, sample_config(sample, args)) for sample in samples],
    }
    print(json.dumps(plan, indent=2), flush=True)
    if not args.submit:
        return
    dirty = subprocess.check_output(
        ["git", "-C", str(REPOSITORY), "status", "--porcelain", "--untracked-files=no"],
        text=True,
    ).strip()
    if dirty:
        parser.error("Commit tracked source changes before submission.")
    if not args.proxy:
        parser.error("--proxy or X509_USER_PROXY is required for submission.")
    time_left = int(subprocess.check_output(
        ["voms-proxy-info", "--file", args.proxy, "--timeleft"], text=True
    ).strip())
    if time_left < 3600:
        parser.error("The CMS proxy needs at least one hour of remaining validity.")
    args.work_area.mkdir(parents=True, exist_ok=True)
    (args.work_area / "crab_projects").mkdir(exist_ok=True)
    (args.work_area / "submission_plan.json").write_text(json.dumps(plan, indent=2) + "\n")
    for sample in samples:
        receipt_path = args.work_area / f"submission_{sample}.json"
        if receipt_path.exists():
            receipt = json.loads(receipt_path.read_text())
            if receipt.get("result", {}).get("commandStatus") == "SUCCESS":
                print(f"Already accepted: {receipt['result']['uniquerequestname']}", flush=True)
                continue
        config = sample_config(sample, args)
        project = Path(describe(sample, config)["project_dir"])
        if project.exists():
            parser.error(f"{project} already exists. Check server acceptance before retrying.")
        print(f"Submitting {sample}", flush=True)
        # Each submission imports the CMSSW pset in its own process.
        process = multiprocessing.Process(
            target=submit_sample, args=(sample, args, source_commit)
        )
        process.start()
        process.join()
        if process.exitcode != 0:
            raise SystemExit(f"{sample} failed (exit {process.exitcode}); inspect its receipt and log.")


if __name__ == "__main__":
    main()
