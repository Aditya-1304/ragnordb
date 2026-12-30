use super::*;

pub(super) const MAX_TABLET_RETRY_ATTEMPTS: u32 = 3;

const TABLET_RETRY_BACKOFF_BASE_MS: u64 = 5;

const TABLET_RETRY_BACKOFF_MAX_MS: u64 = 100;

/// Budget reserved for transport queueing and forwarding overhead. A remote
/// tablet never receives the full sender-side attempt timeout, so the hop
/// cannot restart or extend that budget.
const FOREGROUND_FORWARD_SAFETY_MARGIN: Duration = Duration::from_millis(100);

/// Encode one conservative remaining budget for a remote node. The wire uses
/// a duration rather than a wall-clock timestamp: independent node clocks
/// cannot safely reconstruct a monotonic deadline. The sender's absolute
/// deadline remains authoritative locally, while the receiver gets only the
/// smaller of the remaining request budget and this attempt's transport
/// budget, minus a fixed forwarding safety margin.
pub(super) fn forwarded_foreground_budget_millis(
    deadline: Instant,
    attempt_timeout: Duration,
) -> Result<u64> {
    let remaining = deadline
        .saturating_duration_since(Instant::now())
        .min(attempt_timeout);
    let safe_budget = remaining
        .checked_sub(FOREGROUND_FORWARD_SAFETY_MARGIN)
        .ok_or_else(|| Error::ProposalUnavailable {
            reason: "foreground RPC has no safe forwarding budget remaining".to_string(),
        })?;
    let millis = safe_budget.as_millis();
    if millis == 0 {
        return Err(Error::ProposalUnavailable {
            reason: "foreground RPC has no safe forwarding budget remaining".to_string(),
        });
    }
    u64::try_from(millis)
        .map_err(|_| Error::InvalidArgument("foreground RPC deadline overflowed".to_string()))
}

pub(super) fn retry_backoff(attempt: u32, remaining: Duration) -> Duration {
    let multiplier = 1_u64 << attempt.min(20);
    let delay_ms = TABLET_RETRY_BACKOFF_BASE_MS
        .saturating_mul(multiplier)
        .min(TABLET_RETRY_BACKOFF_MAX_MS);
    Duration::from_millis(delay_ms).min(remaining)
}

/// Reserve part of the caller's deadline for each remaining replica attempt.
///
/// A stopped peer can accept an outbound frame and then provide no response
/// until the transport timeout. Giving the first attempt the entire statement
/// deadline would prevent the gateway from trying a healthy replica, even
/// though the route still contains enough placement information to fail over.
pub(super) fn retry_attempt_timeout(deadline: std::time::Instant, attempt: u32) -> Duration {
    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
    let attempts_left = MAX_TABLET_RETRY_ATTEMPTS.saturating_sub(attempt).max(1);
    if attempts_left == 1 {
        remaining
    } else {
        remaining / attempts_left
    }
}

pub(super) fn mutation_attempt_timeout(deadline: std::time::Instant, attempt: u32) -> Duration {
    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
    if attempt + 1 >= MAX_TABLET_RETRY_ATTEMPTS {
        remaining
    } else {
        remaining * 3 / 4
    }
}

pub(super) fn next_unattempted_replica(
    route: &TabletRoute,
    attempted: &BTreeSet<(RaftGroupId, ReplicaId)>,
) -> Result<(ReplicaId, NodeId)> {
    route
        .validate()
        .map_err(|error| Error::InvalidArgument(error.to_string()))?;
    let mut replicas = route.replicas.iter();
    let mut preferred = route
        .replicas
        .iter()
        .find(|replica| replica.replica_id == route.leader_replica_id)
        .into_iter()
        .chain(replicas.by_ref());
    preferred
        .find(|replica| !attempted.contains(&(route.raft_group_id, replica.replica_id)))
        .map(|replica| (replica.replica_id, replica.node_id))
        .ok_or(Error::LeaderUnknown)
}

pub(super) fn is_retryable_tablet_error(error: &Error) -> bool {
    matches!(
        error,
        Error::NotLeader { .. }
            | Error::LeaderUnknown
            | Error::StaleTabletEpoch { .. }
            | Error::TabletUnavailable { .. }
            | Error::ProposalUnavailable { .. }
    )
}
