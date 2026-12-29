//! Quantitative metadata requires a fully pinned, visible development lineage.
//! Walk each dependency once, even if many published factors share a dataset.
use super::*;

impl LoadedResearchGraph {
    pub(crate) fn verifies_run(
        &self,
        run: &ResearchObjectRef,
        plan: &ResearchObjectRef,
        outputs: &[ResearchObjectRef],
    ) -> bool {
        self.may_display(run)
            && self.may_display(plan)
            && self
                .by_slot
                .get(&run.slot())
                .is_some_and(|(_, deps, emitted)| deps.contains(plan) && emitted == outputs)
    }

    pub(crate) fn may_display(&self, reference: &ResearchObjectRef) -> bool {
        self.displayable.contains(&reference.slot())
            && self
                .by_slot
                .get(&reference.slot())
                .is_some_and(|(env, _, _)| &env.object_ref == reference)
    }

    pub(super) fn resolve_permissions(&mut self, now: i64) {
        let mut pending = BTreeMap::new();
        let mut children: BTreeMap<Slot, Vec<&Slot>> = BTreeMap::new();
        let mut ready = VecDeque::new();
        for (slot, (env, deps, _)) in &self.by_slot {
            if env.visibility_partition != "dev"
                || !matches!(env.quality_status.as_str(), "verified" | "synthetic")
                || !matches!(
                    env.review_state.as_str(),
                    "draft"
                        | "research_only"
                        | "candidate"
                        | "approved"
                        | "rejected"
                        | "archived"
                        | "awaiting_data"
                )
                || env.as_of_ns > now
                || !env.license.display_allowed
                || !env.license.is_active(now)
                || !deps.iter().all(|dep| {
                    self.by_slot.get(&dep.slot()).is_some_and(|(parent, _, _)| {
                        parent.object_ref == *dep
                            && env.license.compatible_downstream(&parent.license)
                    })
                })
            {
                continue;
            }
            for dep in deps {
                children.entry(dep.slot()).or_default().push(slot);
            }
            if deps.is_empty() {
                ready.push_back(slot);
            } else {
                pending.insert(slot, deps.len());
            }
        }
        while let Some(next) = ready.pop_front() {
            self.displayable.insert(next.clone());
            for &child in children.get(next).into_iter().flatten() {
                if let Some(n) = pending.get_mut(child) {
                    *n -= 1;
                    if *n == 0 {
                        ready.push_back(child);
                    }
                }
            }
        }
        self.metadata_by_slot
            .retain(|slot, _| self.displayable.contains(slot));
    }

    pub(super) fn neighbor(
        &self,
        reference: &ResearchObjectRef,
        adjacent: &ResearchObjectRef,
        distance: u32,
        relation: &str,
        tainted_license: bool,
    ) -> ResearchLineageNeighbor {
        let slot = reference.slot();
        let envelope = self
            .by_slot
            .get(&slot)
            .filter(|(env, _, _)| &env.object_ref == reference)
            .map(|(env, _, _)| env.clone());
        let metadata = envelope
            .as_ref()
            .and_then(|_| self.metadata_by_slot.get(&slot));
        let validation = metadata.and_then(|meta| meta.validation_and_holdout.as_ref());
        let gap_count = metadata
            .filter(|m| !m.data_gaps.is_empty())
            .and_then(|m| {
                m.data_gaps
                    .iter()
                    .try_fold(0u64, |n, g| n.checked_add(g.count))
            })
            .filter(|n| *n <= MAX_SAFE_INT);
        let combination_weight = match relation {
            "depends_on" => self.weight(adjacent, reference),
            "consumed_by" => self.weight(reference, adjacent),
            _ => None,
        };
        ResearchLineageNeighbor {
            object_ref: reference.clone(),
            distance,
            relation: relation.to_owned(),
            tainted_license,
            envelope,
            metadata: metadata.cloned(),
            primary_metric: validation.and_then(|v| v.primary_metric.clone()),
            validation_score: validation.and_then(|v| v.validation_score.clone()),
            deflated_score: validation.and_then(|v| v.multiple_testing_deflated_score.clone()),
            gap_count,
            combination_weight,
        }
    }

    fn weight(
        &self,
        owner: &ResearchObjectRef,
        factor: &ResearchObjectRef,
    ) -> Option<ResearchDecimalText> {
        if !self.may_display(owner) || !self.may_display(factor) {
            return None;
        }
        let (_, dependencies, _) = self.by_slot.get(&owner.slot())?;
        if !dependencies.contains(factor) {
            return None;
        }
        let weights = &self
            .metadata_by_slot
            .get(&owner.slot())?
            .combination_weights;
        // Old weight maps lack a kind and digest. Use them only for an
        // unambiguous dependency edge with an independently verified digest.
        weights
            .get(&factor.canonical_uri())
            .or_else(|| {
                if dependencies
                    .iter()
                    .filter(|r| r.id == factor.id && r.version == factor.version)
                    .count()
                    != 1
                {
                    return None;
                }
                weights.get(&format!("{}@{}", factor.id, factor.version))
            })
            .cloned()
    }
}
