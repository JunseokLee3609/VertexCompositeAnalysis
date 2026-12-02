#!/bin/bash
set -e

release_dir="${CMSSW_BASE:?Activate the CMSSW release before submitting Condor jobs}"
export SCRAM_ARCH=el8_amd64_gcc11
source /cvmfs/cms.cern.ch/cmsset_default.sh
pushd "$release_dir/src" >/dev/null
eval "$(scram runtime -sh)"
popd >/dev/null

if [[ -f "$PWD/myProxy" ]]; then
  export X509_USER_PROXY="$PWD/myProxy"
fi
exec "$@"
