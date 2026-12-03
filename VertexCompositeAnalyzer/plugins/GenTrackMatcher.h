#ifndef VertexCompositeAnalysis_VertexCompositeAnalyzer_GenTrackMatcher_h
#define VertexCompositeAnalysis_VertexCompositeAnalyzer_GenTrackMatcher_h

#include <map>
#include <unordered_map>
#include <utility>
#include <vector>

#include "DataFormats/HepMCCandidate/interface/GenParticle.h"
#include "DataFormats/PatCandidates/interface/PackedGenParticle.h"
#include "DataFormats/TrackReco/interface/Track.h"

namespace patcomp {
class GenTrackMatcher {
public:
  GenTrackMatcher(const reco::GenParticleCollection& pruned, const pat::PackedGenParticleCollection& packed,
                  double maxDeltaR, double maxRelativePt);
  const reco::Candidate* match(const reco::Track* track);

private:
  double maxDistanceSquared_;
  double maxRelativePt_;
  int etaSpan_;
  int phiSpan_;
  std::vector<const reco::Candidate*> pool_;
  std::map<std::pair<int, int>, std::vector<unsigned int>> cells_;
  std::unordered_map<const reco::Track*, const reco::Candidate*> cache_;
};
}  // namespace patcomp

#endif
