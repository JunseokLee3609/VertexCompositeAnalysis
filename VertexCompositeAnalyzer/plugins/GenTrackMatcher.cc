#include "VertexCompositeAnalysis/VertexCompositeAnalyzer/plugins/GenTrackMatcher.h"

#include <algorithm>
#include <cmath>
#include <unordered_set>

namespace {
constexpr int phiCells = 180;
constexpr double etaWidth = 0.04;
const double twoPi = 2. * std::acos(-1.);

int phiCell(double phi) {
  double wrapped = std::fmod(phi, twoPi);
  if (wrapped < 0.) wrapped += twoPi;
  return std::min(phiCells - 1, static_cast<int>(wrapped / twoPi * phiCells));
}

bool isHadron(int id) {
  id = std::abs(id);
  return id == 211 || id == 321 || id == 2212;
}
}  // namespace

patcomp::GenTrackMatcher::GenTrackMatcher(const reco::GenParticleCollection& pruned,
                                          const pat::PackedGenParticleCollection& packed,
                                          double maxDeltaR, double maxRelativePt)
    : maxDistanceSquared_(maxDeltaR * maxDeltaR),
      maxRelativePt_(maxRelativePt),
      etaSpan_(static_cast<int>(std::ceil(maxDeltaR / etaWidth))),
      phiSpan_(static_cast<int>(std::ceil(maxDeltaR / (twoPi / phiCells)))) {
  std::unordered_set<unsigned int> represented;
  for (const auto& particle : packed) {
    if (particle.charge() == 0) continue;
    const auto ref = particle.lastPrunedRef();
    if (ref.isNonnull() && ref.isAvailable() && ref->status() == 1) {
      represented.insert(ref.key());
      if (isHadron(ref->pdgId())) pool_.push_back(ref.get());
    } else if (isHadron(particle.pdgId())) {
      pool_.push_back(&particle);
    }
  }
  for (unsigned int i = 0; i < pruned.size(); ++i) {
    const auto& particle = pruned[i];
    if (particle.status() == 1 && particle.charge() != 0 &&
        isHadron(particle.pdgId()) && !represented.count(i)) {
      pool_.push_back(&particle);
    }
  }
  for (unsigned int i = 0; i < pool_.size(); ++i) {
    const auto* particle = pool_[i];
    if (!std::isfinite(particle->eta()) || !std::isfinite(particle->phi())) continue;
    cells_[{static_cast<int>(std::floor(particle->eta() / etaWidth)), phiCell(particle->phi())}].push_back(i);
  }
}

const reco::Candidate* patcomp::GenTrackMatcher::match(const reco::Track* track) {
  if (!track) return nullptr;
  const auto cached = cache_.find(track);
  if (cached != cache_.end()) return cached->second;
  const reco::Candidate* best = nullptr;
  double bestDistance = maxDistanceSquared_;
  if (std::isfinite(track->eta()) && std::isfinite(track->phi()) && track->pt() > 0.) {
    const int eta = static_cast<int>(std::floor(track->eta() / etaWidth));
    const int phi = phiCell(track->phi());
    std::vector<unsigned int> nearby;
    for (int de = -etaSpan_; de <= etaSpan_; ++de) {
      for (int dp = -phiSpan_; dp <= phiSpan_; ++dp) {
        const auto cell = cells_.find({eta + de, (phi + dp + phiCells) % phiCells});
        if (cell != cells_.end()) nearby.insert(nearby.end(), cell->second.begin(), cell->second.end());
      }
    }
    // Equal distances keep the first candidate in the original GEN pool.
    std::sort(nearby.begin(), nearby.end());
    for (unsigned int i : nearby) {
      const auto* particle = pool_[i];
      if (particle->charge() != track->charge() || particle->pt() <= 0.) continue;
      if (std::abs(track->pt() - particle->pt()) / track->pt() >= maxRelativePt_) continue;
      const double dPhi = std::remainder(particle->phi() - track->phi(), twoPi);
      const double dEta = particle->eta() - track->eta();
      const double distance = dEta * dEta + dPhi * dPhi;
      if (distance < bestDistance) {
        best = particle;
        bestDistance = distance;
      }
    }
  }
  cache_.emplace(track, best);
  return best;
}
