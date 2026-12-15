//! One immutable, numeric event plan for task owners. The shared table
//! contains no component slot numbers, scratch storage or futures.
use crate::{Error, Result};

#[derive(Clone, Copy)]
pub struct Rule<H> {
    pub handler: H,
    /// Static categories whose actual instances must be resolved at runtime.
    pub reads: u64,
    pub writes: u64,
}

impl<H> Rule<H> {
    pub fn conflicts<K>(&self, other: &Rule<K>) -> bool {
        self.writes & (other.reads | other.writes) != 0 || self.reads & other.writes != 0
    }
}

pub struct TaskPlan<H> {
    entries: Box<[Option<Rule<H>>]>,
}

impl<H> TaskPlan<H> {
    pub fn compile(
        capacity: usize,
        declarations: impl IntoIterator<Item = (i64, Rule<H>)>,
    ) -> Result<Self> {
        let mut entries: Box<[_]> = std::iter::repeat_with(|| None).take(capacity).collect();
        for (number, rule) in declarations {
            let slot = usize::try_from(number)
                .ok()
                .and_then(|i| entries.get_mut(i))
                .ok_or(Error::InvalidEventKey(number))?;
            if rule.reads | rule.writes == 0 || rule.reads & rule.writes != 0 {
                return Err(Error::InvalidAccess(number));
            }
            if slot.replace(rule).is_some() {
                return Err(Error::DuplicateEventKey(number));
            }
        }
        Ok(Self { entries })
    }

    #[inline]
    pub fn rule(&self, number: u64) -> Option<&Rule<H>> {
        self.entries.get(usize::try_from(number).ok()?)?.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn rule(reads: u64, writes: u64) -> Rule<()> {
        Rule {
            handler: (),
            reads,
            writes,
        }
    }
    #[test]
    fn compile_rejects_implicit_or_duplicate_access() {
        assert!(matches!(
            TaskPlan::compile(3, [(2, rule(0, 0))]),
            Err(Error::InvalidAccess(2))
        ));
        assert!(matches!(
            TaskPlan::compile(3, [(2, rule(1, 1))]),
            Err(Error::InvalidAccess(2))
        ));
        assert!(matches!(
            TaskPlan::compile(3, [(1, rule(2, 0)), (1, rule(0, 1))]),
            Err(Error::DuplicateEventKey(1))
        ));
        let plan = TaskPlan::compile(3, [(1, rule(1, 0)), (2, rule(2, 1))]).unwrap();
        assert!(plan.rule(1).unwrap().conflicts(plan.rule(2).unwrap()));
        assert!(!plan.rule(1).unwrap().conflicts(plan.rule(1).unwrap()));
        assert!(plan.rule(u64::MAX).is_none());
    }
}
