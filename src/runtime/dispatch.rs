//! 公共入口只分发命令、组合任务视图和管理驱动生命周期。
use super::{BtState, BtTask, Config, DriverState, Ed2kState, Ed2kTask, Request, TaskStatus};
use crate::{EngineHandle, Error, Protocol, TaskId, network::Limits};
use tokio::{sync::mpsc, task::JoinHandle};

struct Dispatcher {
    bt: super::bittorrent::Registry,
    ed2k: super::edonkey::Registry,
    http: super::http::Scheduler,
    h: EngineHandle,
    network: Limits,
}

impl Dispatcher {
    // 每一项只读内存中的登记表和 watch，不对控制器发起额外的逐任务请求。
    fn status(&self, id: TaskId, mut view: crate::controller::TaskView) -> TaskStatus {
        let driver = match view.task.protocol {
            Protocol::Http => DriverState::Http(self.http.state(id, view.task.download)),
            Protocol::Bt => {
                DriverState::Bt(self.bt.state(id, BtState::AwaitingSource, BtTask::state))
            }
            Protocol::Ed2k => DriverState::Ed2k(self.ed2k.jobs.state(
                id,
                Ed2kState::AwaitingSource,
                Ed2kTask::state,
            )),
        };
        // 驱动进入等待或失败时立即停止展示速率，控制器仍会结算最后一段正文。
        if !matches!(
            driver,
            DriverState::Http(super::HttpState::Running)
                | DriverState::Bt(BtState::Downloading)
                | DriverState::Ed2k(Ed2kState::Downloading)
        ) {
            view.rates.download_rate = 0;
        }
        if !matches!(
            driver,
            DriverState::Bt(BtState::Downloading | BtState::Seeding)
                | DriverState::Ed2k(Ed2kState::Downloading | Ed2kState::Sharing)
        ) {
            view.rates.upload_rate = 0;
        }
        TaskStatus { id, view, driver }
    }

    async fn drive(&mut self, mut incoming: mpsc::Receiver<Request>) -> Result<(), Error> {
        let mut updates = self.h.updates.clone();
        loop {
            tokio::select! {
                request = incoming.recv() => match request {
                    None => return Ok(()),
                    Some(Request::BtInbound(config,reply)) => {
                        let _=reply.send(self.bt.matching(&config)
                            .filter(|t| matches!(t.state(),super::BtState::Downloading|super::BtState::Seeding))
                            .map(super::BtTask::id).collect());
                        continue;
                    }
                    Some(Request::EdInbound(config,reply)) => {
                        let _=reply.send(self.ed2k.jobs.matching(&config)
                            .filter(|t| matches!(t.state(),super::Ed2kState::Downloading|super::Ed2kState::Sharing))
                            .map(super::Ed2kTask::weak).collect());
                        continue;
                    }
                    Some(Request::Ed2k(request)) => {
                        self.ed2k.request(request, &self.h, self.network).await;
                        continue;
                    }
                    Some(Request::Bt(request)) => {
                        self.bt.request(request, &self.h, self.network).await;
                        continue;
                    }
                    Some(Request::State(id,view,reply)) => {
                        let _ = reply.send(self.status(id, view));
                        continue;
                    }
                    Some(Request::List(rows, reply)) => {
                        if !reply.is_closed() {
                            let _ = reply.send(rows.into_iter().map(|(id, view)| self.status(id, view)).collect());
                        }
                        continue;
                    }
                    Some(Request::Bind(target,source,reply)) => {
                        let _ = reply.send(self.http.bind(target,source).await);
                    }
                    Some(Request::Retry(id,reply)) => {
                        let _ = reply.send(self.http.retry(id).await);
                    }
                },
                changed = updates.changed() => changed.map_err(|_| Error::Closed)?,
                result = self.bt.reap() => { result?; self.h.events.publish(); continue; }
                result = self.ed2k.jobs.reap() => { result?; self.h.events.publish(); continue; }
                result = self.http.changed() => result?,
            }
            updates.borrow_and_update();
            if !incoming.is_closed() {
                self.bt.prune(&self.h).await?;
                self.ed2k.jobs.prune(&self.h).await?;
                self.http.schedule().await?;
            }
        }
    }
}

pub(super) async fn run(
    h: EngineHandle,
    config: Config,
    incoming: mpsc::Receiver<Request>,
    worker: JoinHandle<()>,
) -> Result<(), Error> {
    let mut dispatcher = Dispatcher {
        bt: Default::default(),
        ed2k: Default::default(),
        network: config.network,
        http: super::http::Scheduler::new(
            h.clone(),
            config.http,
            config.retry,
            config.http_jobs.get(),
        ),
        h,
    };
    let result = dispatcher.drive(incoming).await;
    let (bt_stopped, ed2k_stopped, ()) = tokio::join!(
        dispatcher.bt.shutdown(),
        dispatcher.ed2k.jobs.shutdown(),
        dispatcher.http.shutdown(),
    );
    let stopped = dispatcher.h.shutdown().await;
    worker.await.map_err(|_| Error::Closed)?;
    dispatcher.h.network().drain_services().await;
    result.and(bt_stopped).and(ed2k_stopped).and(stopped)
}
