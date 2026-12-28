//! 只有单写者发布已提交的设置。令牌、排队和统计始终由引擎已有的 Bandwidth 管理。
use super::super::{LimitView, SavedLimit, TrafficView};
use super::{Command, Error, OperationId, TaskId, Worker};
use crate::{Direction, Protocol, Scope, bandwidth::Flow, network::ConnectionId};

impl Worker {
    fn validate_scope(&self, scope: Scope, writing: bool) -> Result<(), Error> {
        let (protocol, direction) = match scope {
            Scope::Task(id, direction) => {
                let task = self.engine.snapshot(id)?;
                if writing && task.deleting {
                    return Err(Error::Deleting);
                }
                (task.protocol, direction)
            }
            Scope::Peer(..) => return Err(Error::Unsupported),
            Scope::Protocol(protocol, direction) => (protocol, direction),
            Scope::Combined | Scope::Direction(_) => return Ok(()),
        };
        if protocol == Protocol::Http && direction == Direction::Upload {
            return Err(Error::Unsupported);
        }
        Ok(())
    }

    pub(super) fn check_limit(
        &self,
        scope: Scope,
        expected: Option<OperationId>,
    ) -> Result<(), Error> {
        self.validate_scope(scope, true)?;
        if self.limits.get(&scope).map(|rule| rule.revision) != expected {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    fn install(&mut self, scope: Scope, rule: SavedLimit) {
        self.engine.bandwidth().set_limit(scope, rule.limit);
        self.limits.insert(scope, rule);
    }

    pub(super) fn restore_limits(&mut self, rules: Vec<(Scope, SavedLimit)>) -> Result<(), Error> {
        for (scope, rule) in rules {
            self.validate_scope(scope, false)
                .map_err(|_| Error::InvalidStore)?;
            self.install(scope, rule);
        }
        Ok(())
    }

    pub(super) fn publish_settings(&mut self, revision: OperationId, command: &Command) {
        match *command {
            Command::SetLimit { scope, limit, .. } => {
                self.install(scope, SavedLimit { limit, revision });
                self.refresh_clock();
            }
            Command::ReplaceBt(id) | Command::Remove(id) | Command::Purge(id) => {
                for dir in [Direction::Download, Direction::Upload] {
                    self.limits.remove(&Scope::Task(id, dir));
                }
            }
            Command::SetSlots(slots) => {
                self.network.set_download_slots(slots.downloads);
                self.scheduler.slots = slots;
                self.slots_set = true;
                self.refresh_clock();
            }
            _ => {}
        }
    }

    fn layers(&self, scopes: &[Scope]) -> Vec<LimitView> {
        scopes
            .iter()
            .copied()
            .zip(self.engine.bandwidth().inspect(scopes))
            .map(|(scope, (current, usage, waiting))| LimitView {
                scope,
                saved: self.limits.get(&scope).copied(),
                current,
                usage,
                waiting,
            })
            .collect()
    }

    pub(super) fn limit_view(&self, scope: Scope) -> Result<LimitView, Error> {
        self.validate_scope(scope, false)?;
        Ok(self.layers(&[scope])[0])
    }

    pub(super) fn traffic_view(
        &self,
        id: TaskId,
        direction: Direction,
        connection: Option<ConnectionId>,
    ) -> Result<TrafficView, Error> {
        let protocol = self.engine.snapshot(id)?.protocol;
        if protocol == Protocol::Http && direction == Direction::Upload {
            return Err(Error::Unsupported);
        }
        let mut scopes = Flow(id, protocol, direction).scopes().to_vec();
        if let Some(target) = connection
            && let Some(peer) = self.network.connection_peer(id, target)?
        {
            scopes.push(Scope::Peer(peer.protocol, peer.id, direction));
        }
        Ok(TrafficView {
            layers: self.layers(&scopes),
        })
    }
}
