//! Switch step for routing messages to different targets.

use serde::{Deserialize, Serialize};

use crate::common::message::Message;
use crate::error::{Error, Result};
use crate::transform::filter::{FilterStep, FilterStepConfig};
use crate::transform::step::MultiStep;

/// Switch step configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SwitchStepConfig {
    /// Route list evaluated in order
    pub routes: Vec<SwitchRouteConfig>,
    /// Optional default targets when no routes match
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_to: Option<Vec<String>>,
}

/// Single switch route
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SwitchRouteConfig {
    /// Condition to match
    pub when: FilterStepConfig,
    /// Target list for this route
    pub to: Vec<String>,
}

struct CompiledRoute {
    filter: FilterStep,
    to: Vec<String>,
}

/// Switch step implementation
pub struct SwitchStep {
    routes: Vec<CompiledRoute>,
    default_to: Option<Vec<String>>,
}

impl SwitchStep {
    /// Create a new switch step
    pub fn new(config: SwitchStepConfig) -> Result<Self> {
        if config.routes.is_empty() {
            return Err(Error::config("switch step requires at least one route"));
        }

        let mut routes = Vec::with_capacity(config.routes.len());
        for route in config.routes {
            if route.to.is_empty() {
                return Err(Error::config("switch step route requires non-empty 'to'"));
            }
            let filter = FilterStep::new(route.when)?;
            routes.push(CompiledRoute {
                filter,
                to: route.to,
            });
        }

        if let Some(default_to) = &config.default_to
            && default_to.is_empty()
        {
            return Err(Error::config("switch step default_to must be non-empty"));
        }

        Ok(Self {
            routes,
            default_to: config.default_to,
        })
    }
}

impl MultiStep for SwitchStep {
    fn step_type(&self) -> &'static str {
        "switch"
    }

    fn process(&self, msg: Message) -> Result<Vec<Message>> {
        let mut outputs = Vec::new();

        for route in &self.routes {
            for mut routed in route.filter.process(msg.clone())? {
                routed.meta.route_targets = Some(route.to.clone());
                outputs.push(routed);
            }
        }

        if outputs.is_empty()
            && let Some(default_to) = &self.default_to
        {
            let mut routed = msg;
            routed.meta.route_targets = Some(default_to.clone());
            outputs.push(routed);
        }

        Ok(outputs)
    }
}
