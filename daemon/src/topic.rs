//! Bus topic pattern matching (base spec §8.2). Ported from V3 (`bus/topic.rs`).
//!
//! `*` matches exactly one segment, `#` matches zero or more segments.
//! Dot-separated. No partial (intra-segment) matching.

pub fn matches(pattern: &str, topic: &str) -> bool {
    let p_segs: Vec<&str> = pattern.split('.').collect();
    let t_segs: Vec<&str> = topic.split('.').collect();
    match_segs(&p_segs, &t_segs)
}

fn match_segs(p: &[&str], t: &[&str]) -> bool {
    match (p.first(), t.first()) {
        (None, None) => true,
        (Some(&"#"), _) => {
            if p.len() == 1 {
                return true;
            }
            for i in 0..=t.len() {
                if match_segs(&p[1..], &t[i..]) {
                    return true;
                }
            }
            false
        }
        (Some(&"*"), Some(_)) => match_segs(&p[1..], &t[1..]),
        (Some(ps), Some(ts)) if ps == ts => match_segs(&p[1..], &t[1..]),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wildcard_single() {
        assert!(matches("calc.*", "calc.result"));
        assert!(!matches("calc.*", "calc.sub.result"));
    }

    #[test]
    fn test_wildcard_multi() {
        assert!(matches("calc.#", "calc.sub.result"));
        assert!(matches("calc.#", "calc"));
        assert!(matches("#", "payment.transaction.complete"));
        assert!(matches("*.transaction.*", "payment.transaction.complete"));
    }

    #[test]
    fn test_exact() {
        assert!(matches("calc.result", "calc.result"));
        assert!(!matches("calc.result", "calc.other"));
    }

    #[test]
    fn test_empty() {
        assert!(!matches("calc.*", "calc"));
        assert!(matches("calc.#", "calc"));
    }
}
