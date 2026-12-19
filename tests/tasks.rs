use download_kernel::{
    Download, Engine, Error,
    Protocol::{self, *},
    Share, SharePolicy, TaskKey,
};
use std::io::ErrorKind;

fn key(protocol: Protocol) -> TaskKey {
    TaskKey {
        protocol,
        fingerprint: "resource".into(),
        destination: "user/target".into(),
    }
}

#[test]
fn duplicate_add_preserves_intent_and_paused_tasks_have_no_runs() {
    let mut e = Engine::default();
    let id = e.add(key(Http), 10, true).unwrap();
    assert_eq!(e.add(key(Http), 10, false), Ok(id));
    assert_eq!(e.add(key(Http), 9, false), Err(Error::Conflict));
    assert_eq!(e.download(id).err(), Some(Error::Paused));
    assert_ne!(id, e.add(key(Bt), 10, true).unwrap());
    e.resume(id).unwrap();
    assert_eq!(e.snapshot(id).unwrap().download, Download::Queued);
}

#[test]
fn http_never_shares_and_overlapping_verified_ranges_count_once() {
    let mut e = Engine::default();
    let id = e.add(key(Http), 12, false).unwrap();
    let down = e.download(id).unwrap();
    assert_eq!(e.verified(&down, 5..13), Err(Error::InvalidInput));
    e.verified(&down, 7..12).unwrap();
    e.verified(&down, 0..4).unwrap();
    e.verified(&down, 1..3).unwrap();
    assert_eq!(e.snapshot(id).unwrap().verified, 9);
    assert_eq!(e.complete(&down), Err(Error::NotVerified));
    e.verified(&down, 3..10).unwrap();
    e.complete(&down).unwrap();
    assert_eq!(e.snapshot(id).unwrap().verified, 12);
    assert_eq!(e.snapshot(id).unwrap().share, Share::Unsupported);
    assert_eq!(e.upload(id, 0..1).err(), Some(Error::Unsupported));
    assert_eq!(e.set_sharing(id, true), Err(Error::Unsupported));
}

#[tokio::test]
async fn share_during_and_after_download_without_a_default_cutoff() {
    for protocol in [Bt, Ed2k] {
        let mut e = Engine::default();
        let id = e.add(key(protocol), 10, false).unwrap();
        let down = e.download(id).unwrap();
        assert_eq!(e.snapshot(id).unwrap().share, Share::Waiting);
        e.verified(&down, 3..8).unwrap();
        assert_eq!(e.upload(id, 2..5).err(), Some(Error::NotVerified));
        assert_eq!(e.upload(id, 5..9).err(), Some(Error::NotVerified));
        let up = e.upload(id, 4..8).unwrap();
        assert_eq!(
            up.transfer(3, 5, Ok).await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(up.transfer(5, 10, Ok).await.unwrap(), 3);
        assert_eq!(e.complete(&up), Err(Error::Stale));
        e.verified(&down, 0..10).unwrap();
        e.complete(&down).unwrap();
        assert!(down.is_cancelled());
        for _ in 0..10 {
            assert_eq!(up.transfer(4, 4, Ok).await.unwrap(), 4);
        }
        assert_eq!(e.snapshot(id).unwrap().uploaded, 43);
        assert!(!up.is_cancelled());
        assert_eq!(e.download(id).err(), Some(Error::Completed));
        drop(up);
        assert_eq!(e.snapshot(id).unwrap().share, Share::Available);
    }
}

#[tokio::test]
async fn three_times_includes_early_upload_and_clamps_the_final_write() {
    for protocol in [Bt, Ed2k] {
        let mut e = Engine::default();
        let id = e.add(key(protocol), 10, false).unwrap();
        e.set_policy(id, SharePolicy::Ratio(3.try_into().unwrap()))
            .unwrap();
        let down = e.download(id).unwrap();
        e.verified(&down, 0..10).unwrap();
        let up = e.upload(id, 0..10).unwrap();
        up.transfer(0, 10, |_| Ok(7)).await.unwrap();
        e.complete(&down).unwrap();
        for n in [10, 10, 3] {
            assert_eq!(up.transfer(0, 10, Ok).await.unwrap(), n);
        }
        assert!(up.is_cancelled());
        assert_eq!(e.snapshot(id).unwrap().uploaded, 30);
        assert_eq!(e.upload(id, 0..1).err(), Some(Error::SharingStopped));
        drop(up);
        assert_eq!(e.snapshot(id).unwrap().share, Share::TargetReached);
        e.set_policy(id, SharePolicy::Unlimited).unwrap();
        assert!(e.upload(id, 0..1).is_ok());
    }
}

#[tokio::test]
async fn two_peers_cannot_both_send_the_last_ratio_bytes() {
    use std::{
        pin::pin,
        task::{Context, Poll, Waker},
    };
    let mut e = Engine::default();
    let id = e.add(key(Ed2k), 10, false).unwrap();
    let down = e.download(id).unwrap();
    e.verified(&down, 0..10).unwrap();
    e.set_policy(id, SharePolicy::Ratio(1.try_into().unwrap()))
        .unwrap();
    e.complete(&down).unwrap();
    let first = e.upload(id, 0..10).unwrap();
    let second = e.upload(id, 0..10).unwrap();
    // 第一笔已获批但未结算时，模拟另一条连接也就绪。
    let n = first
        .transfer(0, 7, |n| {
            assert_eq!(n, 7);
            let mut pending = pin!(second.transfer(0, 10, Ok));
            let Poll::Ready(other) = pending
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            else {
                panic!("second peer must be able to take the remaining credit")
            };
            assert_eq!(other.unwrap(), 3);
            Ok(4)
        })
        .await
        .unwrap();
    assert_eq!(n, 4);
    assert_eq!(second.transfer(0, 10, Ok).await.unwrap(), 3);
    assert!(first.is_cancelled() && second.is_cancelled());
    assert_eq!(e.snapshot(id).unwrap().uploaded, 10);
}

#[tokio::test]
async fn reaching_ratio_early_does_not_stop_download_or_early_sharing() {
    let mut e = Engine::default();
    let id = e.add(key(Bt), 4, false).unwrap();
    let down = e.download(id).unwrap();
    e.set_policy(id, SharePolicy::Ratio(1.try_into().unwrap()))
        .unwrap();
    e.verified(&down, 0..2).unwrap();
    let up = e.upload(id, 0..2).unwrap();
    for _ in 0..3 {
        up.transfer(0, 2, Ok).await.unwrap();
    }
    assert!(!up.is_cancelled());
    e.verified(&down, 2..4).unwrap();
    e.complete(&down).unwrap();
    assert!(up.is_cancelled());
    assert_eq!(e.snapshot(id).unwrap().download, Download::Completed);
}

#[test]
fn pause_drains_old_handles_and_respects_explicit_share_stop() {
    let mut e = Engine::default();
    let id = e.add(key(Ed2k), 4, false).unwrap();
    let down = e.download(id).unwrap();
    e.verified(&down, 0..2).unwrap();
    let up = e.upload(id, 0..2).unwrap();
    e.set_sharing(id, false).unwrap();
    assert!(up.is_cancelled() && !down.is_cancelled());
    e.pause(id).unwrap();
    assert_eq!(e.snapshot(id).unwrap().download, Download::Stopping);
    assert_eq!(e.verified(&down, 2..4), Err(Error::Stale));
    drop(down);
    assert_eq!(e.resume(id), Err(Error::Draining));
    drop(up);
    e.resume(id).unwrap();
    assert_eq!(e.snapshot(id).unwrap().share, Share::Stopped);
    assert_eq!(e.snapshot(id).unwrap().verified, 2);
    e.set_sharing(id, true).unwrap();
    assert!(e.upload(id, 0..2).is_ok());
}

#[test]
fn stop_on_completion_preserves_the_file_and_can_be_reconfigured() {
    let mut e = Engine::default();
    let id = e.add(key(Ed2k), 1, false).unwrap();
    e.set_policy(id, SharePolicy::StopOnCompletion).unwrap();
    let down = e.download(id).unwrap();
    e.verified(&down, 0..1).unwrap();
    let up = e.upload(id, 0..1).unwrap();
    assert!(!up.is_cancelled());
    e.complete(&down).unwrap();
    assert!(up.is_cancelled());
    drop((down, up));
    e.pause(id).unwrap();
    e.resume(id).unwrap();
    assert_eq!(e.snapshot(id).unwrap().share, Share::TargetReached);
    assert_eq!(e.snapshot(id).unwrap().download, Download::Completed);
    e.set_policy(id, SharePolicy::Unlimited).unwrap();
    assert!(e.upload(id, 0..1).is_ok());
}

#[test]
fn remove_waits_for_both_directions_and_readd_has_a_new_identity() {
    let mut e = Engine::default();
    let id = e.add(key(Bt), 4, false).unwrap();
    let down = e.download(id).unwrap();
    e.verified(&down, 0..2).unwrap();
    let up = e.upload(id, 0..2).unwrap();
    assert_eq!(e.remove(id), Err(Error::Draining));
    assert!(down.is_cancelled() && up.is_cancelled());
    assert_eq!(e.add(key(Bt), 4, false), Err(Error::Deleting));
    assert_eq!(e.resume(id), Err(Error::Deleting));
    drop(down);
    assert_eq!(e.remove(id), Err(Error::Draining));
    drop(up);
    e.remove(id).unwrap();
    assert_eq!(e.snapshot(id), Err(Error::Missing));
    let next = e.add(key(Bt), 4, false).unwrap();
    assert_ne!(next, id);
    assert_eq!(e.snapshot(next).unwrap().verified, 0);
}
