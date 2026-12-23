use redhaven_tenant_contract::{Current, Id, TenantTable};

use crate::error::{Error, NoTenant};
use crate::feed::Feed;

pub(crate) const RUNS: &str = "conveyance_runs";
pub(crate) const STAGING: &str = "conveyance_staging";
pub(crate) const QUARANTINE: &str = "conveyance_quarantine";
pub(crate) const COLUMN: &str = "tenant_id";
const LONGEST_ID: usize = 63;

redhaven_tenant_contract::tenant_table!(TenantTable::new(RUNS, COLUMN));
redhaven_tenant_contract::tenant_table!(TenantTable::new(STAGING, COLUMN));
redhaven_tenant_contract::tenant_table!(TenantTable::new(QUARANTINE, COLUMN));

pub(crate) struct Tenant(Option<Id>);

impl Tenant {
    pub(crate) fn of<F: Feed>() -> Result<Self, Error> {
        let tenancy = redhaven_tenant_contract::tenancy().is_some();
        tenant_of(
            redhaven_tenant_contract::current(),
            tenancy,
            F::CENTRAL,
            F::NAME,
        )
    }

    pub(crate) fn only() -> Result<Self, NoTenant> {
        match redhaven_tenant_contract::current() {
            Current::Tenant(id) if !id.as_str().is_empty() => Ok(Self(Some(id))),
            _ => Err(NoTenant),
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        self.0.as_ref().map_or("", Id::as_str)
    }

    pub(crate) fn id(&self) -> Option<String> {
        self.0.as_ref().map(|id| id.as_str().to_owned())
    }
}

fn tenant_of(
    current: Current,
    tenancy: bool,
    central: bool,
    feed: &'static str,
) -> Result<Tenant, Error> {
    match current {
        Current::Tenant(_) if tenancy && central => Err(Error::CentralInTenant { feed }),
        Current::Tenant(id) => {
            let length = id.as_str().chars().count();
            if !(1..=LONGEST_ID).contains(&length) {
                return Err(Error::InvalidTenant { feed, length });
            }
            Ok(Tenant(Some(id)))
        }
        Current::Central if tenancy && !central => Err(Error::TenantInCentral { feed }),
        Current::Outside if tenancy => Err(Error::Outside { feed }),
        Current::Central | Current::Outside => Ok(Tenant(None)),
        _ => Err(Error::UnknownScope { feed }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tenant(id: &str) -> Current {
        Current::Tenant(Id::from(id))
    }

    fn decided(current: Current, tenancy: bool, central: bool) -> Result<String, String> {
        tenant_of(current, tenancy, central, "customers")
            .map(|tenant| tenant.as_str().to_owned())
            .map_err(|error| format!("{error:?}"))
    }

    #[test]
    fn without_a_tenancy_package_the_work_in_a_tenant_has_the_tenant_and_all_else_has_none() {
        for central in [false, true] {
            assert_eq!(decided(tenant("acme"), false, central), Ok("acme".into()));
            assert_eq!(decided(Current::Central, false, central), Ok(String::new()));
            assert_eq!(decided(Current::Outside, false, central), Ok(String::new()));
        }
    }

    #[test]
    fn with_a_tenancy_package_a_feed_runs_in_a_tenant_or_in_central_alone() {
        let error = |name: &str| Err(format!("{name} {{ feed: \"customers\" }}"));

        assert_eq!(decided(tenant("acme"), true, false), Ok("acme".into()));
        assert_eq!(
            decided(tenant("acme"), true, true),
            error("CentralInTenant")
        );
        assert_eq!(decided(Current::Central, true, true), Ok(String::new()));
        assert_eq!(
            decided(Current::Central, true, false),
            error("TenantInCentral")
        );
        for central in [false, true] {
            assert_eq!(decided(Current::Outside, true, central), error("Outside"));
        }
    }

    #[test]
    fn a_tenant_s_id_has_1_to_63_characters() {
        let longest = "ä".repeat(63);
        for tenancy in [false, true] {
            assert_eq!(
                decided(tenant(&longest), tenancy, false),
                Ok(longest.clone())
            );
            for (id, length) in [(String::new(), 0), ("a".repeat(64), 64)] {
                let invalid = format!("InvalidTenant {{ feed: \"customers\", length: {length} }}");
                assert_eq!(decided(tenant(&id), tenancy, false), Err(invalid));
            }
        }
    }
}
