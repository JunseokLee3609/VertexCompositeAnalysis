# VertexCompositeAnalysis

Resonace decay reconstruction algorithms with ```VertexCompositeCandiate``` collection in cmssw. Compatible with 2023 PbPb datafomat. The package is fully orthogonal to the ```HiForest``` framework to be combined with other objects.

This branch support several channels, and to be updated in the future.
- $D^{0} \to K+\pi$
- $D^{*+/-} \to D^{0} + \pi \to K+\pi+\pi$
- $D^{+/-} \to K+\pi+\pi$

The  $D^{*+/-}$ decay involves 2-layer decay involving a $D^{0}$, thus first runs off from $D^{0}$ decay channel.

## Package description 
The package includes two section ```VertexCompositeProducer``` for candidate reconstruction, ```VertexCompositeAnalyzer``` for tree/Ntuplizer modules. 

- Producers includes candidate producer and fitter for each candidate.
    - E.g. ```VertexCompositeProducer/python/generalD0Candidates_cfi.py```
- For skimming, one can choose to save objects in tree or flat Ntuple. Refer to ```VertexCompositeAnalyzer/python/d0analyzer_tree_cfi.py``` for tree and ```VertexCompositeAnalyzer/python/d0analyzer_ntp_cfi``` for flat Ntuple.

Be aware of the default reconstruction parameters and check if it fits your requirements.

## To Do's
- Configuration for MC (easy)
- Update to latest event selection modules and GO's (easy)
- Decay channels involving leptonic decay, probably good idea to use subpackage ```HiSkim``` in oniaTree code. (normal)
- Optimize 3-prong decay reco, to avoid looping over hundreds of charged tracks. (need some study)

## How to run

For reconstruction of $D^{0}, D^{*+}$ with 2023 PbPb data
```bash 
#LXplus, bash, cmssw-el8 apptainer

mkdir  <your_directory>
cd <your_directpry>

cmsrel CMSSW_13_2_11

cd CMSSW_13_2_11/src
cmsenv

git clone git@github.com:JunseokLee3609/VertexCompositeAnalysis.git -b an

cd VertexCompositeAnalysis

scram b -j8
cd VertexCompositeProducer/test
```

## Production baselines

| Sample | Stage | Configuration |
| --- | --- | --- |
| PbPb 2023 data | Step 1 | `production/pbpb2023/data/PbPb2023_D0BothAndDStar_MB_cfg_v1_Step1.py` |
| PbPb 2023 data | Step 2 MVA | `production/pbpb2023/data/PbPb2023_D0BothAndDStar_MB_cfg_v2_Step2MVA.py` |
| PbPb 2023 MC | Step 1 | `production/pbpb2023/mc/PbPb2023_D0BothAndDStar_MB_cfg_mc_v1_Step1.py` |
| PbPb 2023 MC | Step 2 MVA | `production/pbpb2023/mc/PbPb2023_D0BothAndDStar_MB_cfg_mc_v2_Step2MVA.py` |

Example:

```bash
cmsRun production/pbpb2023/data/PbPb2023_D0BothAndDStar_MB_cfg_v2_Step2MVA.py
```

## Generate file lists with filegenerator.sh
The `scripts/input_lists/filegenerator.sh` script helps generate indexed file lists from DAS queries or existing files. Each line in the output contains: `<file_path> <index> [<dataset_or_subdir>]`

### Basic usage:
```bash
# Direct from DAS query with range filtering for HIPhysicsRawPrime datasets
scripts/input_lists/filegenerator.sh -Q 'file dataset=/HIPhysicsRawPrime*/HIRun2023A-PromptReco-v2/MINIAOD instance=prod/global' -r '0:3' -o files_rawprime_0_3.list

# From existing file list
scripts/input_lists/filegenerator.sh -i files.txt -o files_indexed.txt

# With custom subdirectory tag (useful for MC)
scripts/input_lists/filegenerator.sh -i files.txt -d nonprompt -o files_nonpromptMC.list
```

### Options:
* `-Q <query>`: Run dasgoclient query directly
* `-r <start:end>`: Filter by index range (e.g., `0:9`, `13:15`)
* `-i <file>`: Input file list
* `-o <file>`: Output file (auto-suffixed with range if `-r` specified)
* `-d <subdir>`: Append subdirectory as 3rd column
* `-b <N>`: Base index (default: 0)
* `-p <auto|N>`: Zero-pad width (default: auto)

Example output format:
```
/store/hidata/HIRun2023A/HIPhysicsRawPrime13/MINIAOD/PromptReco-v2/.../file.root 0000 HIPhysicsRawPrime13
/store/hidata/HIRun2023A/HIPhysicsRawPrime13/MINIAOD/PromptReco-v2/.../file.root 0001 HIPhysicsRawPrime13
```

## Condor

### Submit DATA or MC

From CMSSW after `cmsenv`, use your AFS work area and a writable EOS output path.

```bash
export VCA_OUTPUT_BASE="/eos/user/${USER:0:1}/$USER/DstarAnalysis"
submission/condor/submit_condor.sh data file_Data_HIPhysicsRawPrime13.list tomorrow
submission/condor/submit_condor.sh mc files_nonpromptMC.list tomorrow
```

The proxy is taken from `X509_USER_PROXY` when set, otherwise from `test/myProxy`. No proxy is copied
into version control.

## Local cmsRun and CRAB

`cmsRun <cfg.py> inputFiles=/store/.../input.root`

```bash
export VCA_CRAB_OUT_LFN_DIR=/store/user/your-grid-username/DstarAnalysis
export VCA_CRAB_STORAGE_SITE=T2_CH_CERN
# Optional alternate DATA mask, for a different certified sample selection
# export VCA_CRAB_LUMI_MASK="$CMSSW_BASE/src/VertexCompositeAnalysis/VertexCompositeProducer/test/JSON/Cert_Collisions2023HI_374288_375823_Golden.json"
```

### CRAB submission

CRAB path settings are relative to `submission/crab/`, so submit from that directory:

```bash
cd submission/crab
crab submit -c crabConfig_MB_Step1.py
crab submit -c crabConfig_MB_Step2MVA.py
crab submit -c crabConfig_officialPromptDStar_PAT6.py
```
