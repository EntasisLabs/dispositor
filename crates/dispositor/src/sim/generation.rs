use super::*;
use fake::{
    Fake,
    faker::{address::en::CityName, company::en::CompanyName, name::en::Name},
};
use rand::{Rng, SeedableRng, rngs::StdRng};

pub(super) fn ledger(s: &Scenario) -> Vec<Delivery> {
    s.pages
        .iter()
        .flatten()
        .flat_map(|r| {
            s.destinations.iter().map(move |d| Delivery {
                destination: d.clone(),
                id: r.id.clone(),
                cents: r.amount.checked_mul(100).unwrap(),
                company: r.company.clone(),
                contact: r.contact.clone(),
                city: r.city.clone(),
            })
        })
        .collect()
}
pub(super) fn generate(seed: u64, records: usize, page_size: usize, fanout: usize) -> Scenario {
    assert!((1..=100).contains(&page_size) && (1..=8).contains(&fanout));
    assert!((1..=100 * page_size).contains(&records));
    let mut rng = StdRng::seed_from_u64(seed);
    let mut fault_rng = StdRng::seed_from_u64(seed ^ 0xfacade);
    let rows: Vec<_> = (0..records)
        .map(|i| Record {
            id: format!("invoice-{seed}-{i}"),
            amount: rng.random_range(1..100_000),
            company: CompanyName().fake_with_rng(&mut rng),
            contact: Name().fake_with_rng(&mut rng),
            city: CityName().fake_with_rng(&mut rng),
        })
        .collect();
    let destinations: Vec<_> = (0..fanout).map(|i| format!("d{i}")).collect();
    let fault = Fault {
        kind: FaultKind::AppliedThen503,
        destination: destinations[fault_rng.random_range(0..fanout)].clone(),
        record: rows[fault_rng.random_range(0..records)].id.clone(),
        active_at_ms: 0,
        recover_at_ms: 1000,
    };
    let mut s = Scenario {
        version: 1,
        seed,
        run: format!("lab-{seed}"),
        pages: rows.chunks(page_size).map(|p| p.to_vec()).collect(),
        destinations,
        fault,
        expected: vec![],
    };
    s.expected = ledger(&s);
    s.validate();
    s
}
#[test]
fn seeded_fake_generation() {
    let s = generate(42, 103, 10, 3);
    assert_eq!(json!(s), json!(generate(42, 103, 10, 3)));
    assert_ne!(json!(s.pages), json!(generate(43, 103, 10, 3).pages));
    assert_eq!(s.expected.len(), 309);
}
