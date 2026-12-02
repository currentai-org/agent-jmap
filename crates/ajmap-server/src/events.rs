//! Real-time EventSource SSE push hub built on `tokio::sync::broadcast`.

use ajmap_protocol::StateChange;
use std::collections::BTreeMap;
use tokio::sync::broadcast;

/// Internal broadcast message published whenever an account's type state advances.
#[derive(Debug, Clone)]
pub struct AccountStateEvent {
    pub account_id: String,
    /// Map of `<TypeName> -> <newStateToken>`.
    pub type_states: BTreeMap<String, String>,
}

impl AccountStateEvent {
    /// Converts this event into a filtered RFC 8620 [`StateChange`] if any mutated type matches
    /// the subscriber's requested `type_filter` (`None` means wildcard `*`).
    pub fn to_filtered_state_change(&self, type_filter: Option<&[String]>) -> Option<StateChange> {
        let mut matched = BTreeMap::new();
        for (ty, state) in &self.type_states {
            let include = match type_filter {
                None => true,
                Some(allowed) => allowed.iter().any(|a| a == ty),
            };
            if include {
                matched.insert(ty.clone(), state.clone());
            }
        }
        if matched.is_empty() {
            return None;
        }
        let mut changed = BTreeMap::new();
        changed.insert(self.account_id.clone(), matched);
        Some(StateChange::new(changed))
    }
}

/// Fan-out hub for real-time `StateChange` notifications.
#[derive(Debug, Clone)]
pub struct EventHub {
    sender: broadcast::Sender<AccountStateEvent>,
}

impl EventHub {
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity.max(16));
        Self { sender }
    }

    pub fn publish(&self, account_id: String, type_states: BTreeMap<String, String>) {
        if type_states.is_empty() {
            return;
        }
        let _ = self.sender.send(AccountStateEvent {
            account_id,
            type_states,
        });
    }

    pub fn subscribe(&self) -> broadcast::Receiver<AccountStateEvent> {
        self.sender.subscribe()
    }
}
