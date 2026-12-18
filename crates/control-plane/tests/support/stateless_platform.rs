//! The stateless platform `scripts/test-kind-e2e-stateless.sh` deploys, as a
//! kind driver reaches it: its endpoints and credentials, the stateless app's
//! class template and frontline's Prometheus counters.
#![allow(dead_code)]

use std::{env, error::Error, net::SocketAddr, time::Duration};

use control_plane::{
    api::pb::{
        operator_control_plane_client::OperatorControlPlaneClient, template_text_part,
        ContainerPortTemplate, ContainerTemplate, ManifestTemplate, ServicePortTemplate,
        ServiceTemplate, SidecarTemplate, TemplateText, TemplateTextPart, WorkloadKind,
        WorkloadTemplate,
    },
    BearerToken, OptionalBearerTokenInterceptor,
};
use tokio::time::{sleep, Instant};
use tonic::{
    service::interceptor::InterceptedService,
    transport::{Channel, Endpoint},
};

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

pub const WORKLOAD_NAME: &str = "e2e-app";
pub const SIDECAR_PORT: u32 = 15_000;
pub const APP_PORT: u32 = 8080;

#[derive(Clone, Debug)]
pub struct E2eConfig {
    pub namespace: String,
    pub operator_endpoint: String,
    /// The listener carrying the proxy and sidecar services.
    pub workload_endpoint: String,
    pub frontline_addr: SocketAddr,
    pub frontline_metrics_addr: SocketAddr,
    pub app_image: String,
    pub sidecar_image: String,
    pub operator_token: String,
    pub proxy_token: String,
    pub sidecar_token: String,
    pub invalid_token: String,
}

impl E2eConfig {
    pub fn from_env() -> TestResult<Self> {
        Ok(Self {
            namespace: env::var("SLEEPYPODS_E2E_NAMESPACE")
                .unwrap_or_else(|_| "sleepypods-e2e-stateless".to_owned()),
            operator_endpoint: env::var("SLEEPYPODS_E2E_OPERATOR_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:19051".to_owned()),
            workload_endpoint: env::var("SLEEPYPODS_E2E_WORKLOAD_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:19052".to_owned()),
            frontline_addr: env::var("SLEEPYPODS_E2E_FRONTLINE_ADDR")
                .unwrap_or_else(|_| "127.0.0.1:19080".to_owned())
                .parse()?,
            frontline_metrics_addr: env::var("SLEEPYPODS_E2E_FRONTLINE_METRICS_ADDR")
                .unwrap_or_else(|_| "127.0.0.1:19090".to_owned())
                .parse()?,
            app_image: env::var("SLEEPYPODS_E2E_APP_IMAGE")
                .unwrap_or_else(|_| "sleepypods/stateless-app:kind-e2e-stateless".to_owned()),
            sidecar_image: env::var("SLEEPYPODS_E2E_SIDECAR_IMAGE")
                .unwrap_or_else(|_| "sleepypods/sidecar:kind-e2e-stateless".to_owned()),
            operator_token: env::var("SLEEPYPODS_E2E_OPERATOR_TOKEN")
                .unwrap_or_else(|_| "operator-token".to_owned()),
            proxy_token: env::var("SLEEPYPODS_E2E_PROXY_TOKEN")
                .unwrap_or_else(|_| "proxy-token".to_owned()),
            sidecar_token: env::var("SLEEPYPODS_E2E_SIDECAR_TOKEN")
                .unwrap_or_else(|_| "sidecar-token".to_owned()),
            invalid_token: env::var("SLEEPYPODS_E2E_INVALID_TOKEN")
                .unwrap_or_else(|_| "invalid-token".to_owned()),
        })
    }
}

pub type AuthenticatedChannel = InterceptedService<Channel, OptionalBearerTokenInterceptor>;

pub async fn connect_operator(
    endpoint: &str,
    token: &str,
) -> TestResult<OperatorControlPlaneClient<AuthenticatedChannel>> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let channel = Endpoint::from_shared(endpoint.to_owned())?
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(10))
            .connect()
            .await;
        match channel {
            Ok(channel) => {
                return Ok(OperatorControlPlaneClient::with_interceptor(
                    channel,
                    token_interceptor(token)?,
                ));
            }
            Err(error) if Instant::now() < deadline => {
                eprintln!("waiting for operator gRPC endpoint {endpoint}: {error}");
                sleep(Duration::from_secs(1)).await;
            }
            Err(error) => return Err(error.into()),
        }
    }
}

pub fn token_interceptor(token: &str) -> TestResult<OptionalBearerTokenInterceptor> {
    let token = BearerToken::new("kind_e2e_token", token.to_owned())?;
    Ok(OptionalBearerTokenInterceptor::new(Some(&token))?)
}

/// One replica of the stateless app behind the sidecar, with a Service on the
/// app port.
pub fn manifest_template(config: &E2eConfig) -> ManifestTemplate {
    ManifestTemplate {
        workload: Some(WorkloadTemplate {
            kind: WorkloadKind::Deployment as i32,
            name: Some(literal_text(WORKLOAD_NAME)),
            replicas: Some(1),
            app_container: Some(ContainerTemplate {
                name: "app".to_owned(),
                image: Some(literal_text(&config.app_image)),
                ports: vec![ContainerPortTemplate {
                    name: Some("http".to_owned()),
                    container_port: APP_PORT,
                }],
                env: Vec::new(),
            }),
            termination_grace_period_seconds: None,
            start_before_service: true,
        }),
        sidecar: Some(SidecarTemplate {
            name: "sleepypods-sidecar".to_owned(),
            image: Some(literal_text(&config.sidecar_image)),
            listen_port: SIDECAR_PORT,
            mode: None,
            app_protocol: Default::default(),
        }),
        service: Some(ServiceTemplate {
            name: Some(literal_text(WORKLOAD_NAME)),
            ports: vec![ServicePortTemplate {
                name: Some("http".to_owned()),
                port: APP_PORT,
                target_port: APP_PORT,
            }],
        }),
        volumes: Vec::new(),
        raw_objects: Vec::new(),
    }
}

pub fn literal_text(value: &str) -> TemplateText {
    TemplateText {
        parts: vec![TemplateTextPart {
            kind: Some(template_text_part::Kind::Literal(value.to_owned())),
        }],
    }
}

/// The sum of every series of the counter `name` whose labels are exactly
/// `labels`.
pub fn prometheus_counter(body: &str, name: &str, labels: &[(&str, &str)]) -> TestResult<f64> {
    let mut total = 0.0;
    for line in body.lines().filter(|line| !line.starts_with('#')) {
        let mut parts = line.split_whitespace();
        let Some(series) = parts.next() else {
            continue;
        };
        let Some((actual_name, actual_labels)) = series.split_once('{') else {
            continue;
        };
        let Some(actual_labels) = actual_labels.strip_suffix('}') else {
            continue;
        };
        if actual_name != name {
            continue;
        }
        let actual_labels = actual_labels.split(',').collect::<Vec<_>>();
        if actual_labels.len() != labels.len()
            || !labels.iter().all(|(key, value)| {
                actual_labels
                    .iter()
                    .any(|actual| *actual == format!("{key}=\"{value}\""))
            })
        {
            continue;
        }
        let value: f64 = parts
            .next()
            .ok_or("matching metric has no counter value")?
            .parse()?;
        if !value.is_finite() || value < 0.0 {
            return Err("matching metric counter is invalid".into());
        }
        total += value;
    }
    Ok(total)
}
