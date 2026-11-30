use std::sync::atomic::Ordering;

use crate::models::{
    apm_config::ApmConfig, config::DdAgentConfig, datadog_span::DatadogSpan, span::Span,
};

use atomic_float::AtomicF64;
use attohttpc;
use serde_json::to_string;

pub static SAMPLING_RATE: AtomicF64 = AtomicF64::new(0.0);

#[derive(Debug, Clone)]
pub struct DdAgentClient {
    client_sender: crossbeam_channel::Sender<Vec<Span>>,
}

impl DdAgentClient {
    pub fn new(config: &DdAgentConfig) -> Self {
        let (client_sender, client_requests) = crossbeam_channel::unbounded();

        // Only set the global sample rate once when the tracer is set as the global tracer.
        // This must be marked unsafe because we are overwriting a global, but it only gets done
        // once in a process's lifetime.
        SAMPLING_RATE.store(config.apm_config.sample_rate, Ordering::Release);

        for _ in 0..config.num_client_send_threads {
            let env = config.apm_config.env.clone();
            let service = config.apm_config.service.clone();
            let host = config.host.clone();
            let port = config.port.clone();
            let apm_config = config.apm_config.clone();
            let cr_channel = client_requests.clone();
            std::thread::spawn(move || {
                DdAgentClient::thread_loop(
                    cr_channel,
                    env,
                    format!("http://{}:{}/v0.3/traces", host, port),
                    service,
                    apm_config,
                )
            });
        }
        DdAgentClient { client_sender }
    }

    pub fn send(&self, stack: Vec<Span>) {
        self.client_sender.send(stack).unwrap_or_else(|_| {
            println!("Tracing send error: Channel closed!");
        });
    }

    fn thread_loop(
        client_requests: crossbeam_channel::Receiver<Vec<Span>>,
        env: Option<String>,
        endpoint: String,
        service: String,
        apm_config: ApmConfig,
    ) {
        // Loop as long as the channel is open
        while let Ok(stack) = client_requests.recv() {
            let count = stack.len();
            let spans: Vec<Vec<DatadogSpan>> = vec![stack
                .into_iter()
                .map(|s| DatadogSpan::from_span(s, &service, &env, &apm_config))
                .collect()];

            match to_string(&spans) {
                Err(e) => println!("Couldn't encode payload for datadog: {:?}", e),
                Ok(payload) => {
                    let req = attohttpc::post(&endpoint)
                        .header("Content-Length", payload.len() as u64)
                        .header("Content-Type", "application/json")
                        .header("X-Datadog-Trace-Count", count)
                        .text(&payload);

                    match req.send() {
                        Ok(resp) if !resp.is_success() => {
                            println!("error from datadog agent: {:?}", resp)
                        }
                        Err(err) => println!("error sending traces to datadog: {:?}", err),
                        _ => {}
                    }
                }
            }
        }
    }
}
