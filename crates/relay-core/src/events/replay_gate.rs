/// Resolve a replay start against the checked view of the retained stream.
/// The signed wire position is converted to the backend's counter type.
pub(super) fn start<N: Copy + Default + Ord + TryFrom<i64>>(
    after: Option<(i64, bool)>,
    floor: N,
    head: N,
) -> Option<N> {
    match after {
        Some((sequence, true)) => {
            let sequence = N::try_from(sequence).ok()?;
            (floor..=head).contains(&sequence).then_some(sequence)
        }
        None if floor == N::default() => Some(N::default()),
        _ => None,
    }
}
