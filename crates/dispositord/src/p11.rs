//! One atomically published document owns all ingress and scheduled plans.
use super::{io, p01, p03, p10, read_bounded};
use dispositor::{IntegrationPlan, Retirement, Sdk, compile_yaml};
use serde::Deserialize;
use std::{collections::HashMap, net::SocketAddr};
use tokio::net::TcpListener;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    retirement: Mode,
    dockets: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Drain,
    Cancel,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Entry {
    M1 { docket_yaml: String },
    Receiver { package: serde_json::Value },
    Poller { package: serde_json::Value },
    Matrix { package: serde_json::Value },
}

pub(super) fn read(path: &str) -> io::Result<String> {
    String::from_utf8(read_bounded(path, 8 * 1024 * 1024)?)
        .map_err(|_| io::Error::other("desired set must be UTF-8"))
}

fn candidate(text: &str) -> io::Result<(Vec<IntegrationPlan>, Retirement)> {
    let manifest: Manifest =
        serde_json::from_str(text).map_err(|_| io::Error::other("invalid desired set JSON"))?;
    if manifest.version != 1 || manifest.dockets.len() > 64 {
        return Err(io::Error::other(
            "expected desired set version 1 with at most 64 entries",
        ));
    }
    let mut plans = Vec::new();
    for entry in manifest.dockets {
        match entry {
            Entry::M1 { docket_yaml } => plans.push(
                compile_yaml(&docket_yaml).map_err(|_| io::Error::other("invalid M1 docket"))?,
            ),
            Entry::Receiver { package } => {
                plans.push(p01::ready_candidate(&package.to_string())?.plan().clone())
            }
            Entry::Poller { package } => {
                plans.extend_from_slice(p01::poller(&package.to_string(), false)?.plans())
            }
            Entry::Matrix { package } => {
                plans.extend_from_slice(p01::poller(&package.to_string(), true)?.plans())
            }
        }
        if plans.len() > 1024 {
            return Err(io::Error::other(
                "desired set exceeds 1024 expanded dockets",
            ));
        }
    }
    Ok((
        plans,
        match manifest.retirement {
            Mode::Drain => Retirement::Drain,
            Mode::Cancel => Retirement::Cancel,
        },
    ))
}

#[derive(Default)]
pub(super) struct Host {
    listeners: HashMap<String, p10::Ingress>,
}

type Prepared = Vec<(IntegrationPlan, Option<TcpListener>)>;

impl Host {
    async fn prepare(
        &self,
        plans: &[IntegrationPlan],
        management: SocketAddr,
    ) -> io::Result<Prepared> {
        let mut addresses = std::collections::HashSet::new();
        let mut tenant_limits = HashMap::new();
        let mut prepared = Vec::new();
        for plan in plans {
            p03::verify_credentials(plan)?;
            p10::verify(plan)?;
            let Some(profile) = plan.native_receiver() else {
                if plan.docket().webhook {
                    let defaults =
                        dispositor::contracts::docket::http_receiver::HttpReceiverPolicy::default();
                    let policy = plan.http_receiver().unwrap_or(&defaults);
                    let limits = (policy.rate, policy.processing.max_concurrent);
                    if tenant_limits
                        .insert(&plan.docket().tenant, limits)
                        .is_some_and(|old| old != limits)
                    {
                        return Err(io::Error::other(
                            "HTTP routes for one tenant must agree on tenant intake limits",
                        ));
                    }
                }
                continue;
            };
            let addr = profile.listen();
            if let Some(addr) = addr
                && (addr == management || !addresses.insert(addr))
            {
                return Err(io::Error::other("candidate has colliding TCP listeners"));
            }
            if self
                .listeners
                .get(&plan.revision().0)
                .is_some_and(|live| live.matches(plan))
            {
                prepared.push((plan.clone(), None));
                continue;
            }
            let owner =
                addr.and_then(|addr| self.listeners.values().find(|i| i.address() == Some(addr)));
            let socket = p10::prepare(plan, owner).await?;
            prepared.push((plan.clone(), socket));
        }
        Ok(prepared)
    }

    async fn install(&mut self, sdk: &Sdk, prepared: Prepared) {
        let mut incoming = HashMap::new();
        let mut start = Vec::new();
        for (plan, socket) in prepared {
            if self
                .listeners
                .get(&plan.revision().0)
                .is_some_and(|live| live.matches(&plan))
            {
                let live = self
                    .listeners
                    .remove(&plan.revision().0)
                    .expect("checked ingress");
                incoming.insert(plan.revision().0.clone(), live);
            } else {
                start.push((plan, socket));
            }
        }
        // Signal all outgoing sessions together. Their admission was already
        // fenced by the durable commit. Existing durable ACKs may complete.
        let retiring: Vec<_> = self
            .listeners
            .drain()
            .map(|(_, ingress)| ingress.begin_stop())
            .collect();
        for task in retiring {
            let _ = task.await;
        }
        for (plan, socket) in start {
            let revision = plan.revision().0.clone();
            if let Some(ingress) = p10::Ingress::start(sdk.clone(), plan, socket) {
                incoming.insert(revision, ingress);
            }
        }
        self.listeners = incoming;
    }

    pub(super) async fn apply(
        &mut self,
        sdk: &Sdk,
        text: &str,
        management: SocketAddr,
    ) -> io::Result<()> {
        let (plans, retirement) = candidate(text)?;
        let prepared = self.prepare(&plans, management).await?;
        sdk.replace_desired(&plans, retirement)
            .await
            .map_err(io::Error::other)?;
        self.install(sdk, prepared).await;
        Ok(())
    }

    pub(super) async fn resume(&mut self, sdk: &Sdk, management: SocketAddr) -> io::Result<()> {
        let plans = sdk.desired_plans().map_err(io::Error::other)?;
        let prepared = self.prepare(&plans, management).await?;
        sdk.resume_desired().await.map_err(io::Error::other)?;
        self.install(sdk, prepared).await;
        Ok(())
    }

    pub(super) async fn reconcile_ingress(&mut self, sdk: &Sdk) {
        let finished: Vec<_> = self
            .listeners
            .iter()
            .filter(|(_, ingress)| ingress.finished())
            .map(|(revision, _)| revision.clone())
            .collect();
        for revision in finished {
            let ingress = self.listeners.remove(&revision).expect("known ingress");
            if let Some(ingress) = ingress.recover(sdk).await {
                self.listeners.insert(revision, ingress);
            }
        }
    }

    pub(super) async fn stop(mut self) {
        let retiring: Vec<_> = self
            .listeners
            .drain()
            .map(|(_, ingress)| ingress.begin_stop())
            .collect();
        for task in retiring {
            let _ = task.await;
        }
    }
}
