# Async Backup Restore with Observer

A minimal charm that demonstrates a reusable pattern for asynchronous backups and restores with an out-of-process observer that:

- starts background jobs (fake “backup/restore” tasks),

- tracks them via small control files,

- updates juju status while running

- emits a single juju debug-log line when a job finishes (succeeded/failed),

- then clears the terminal message after a short TTL

## How to deploy?

Pack the charm:
```shell
charmcraft pack
```


Deploy:
```shell
juju deploy ./async-observer-demo_ubuntu@24.04-amd64.charm demo
```
## Run actions

Start a backup:

```shell
juju run demo1/0 backup label=daily
```

 
Start a restore from a snapshot id:

```shell
juju run demo1/5 restore snapshot-id=snap-2025-10-01-0100
```

List known backups (dummy list, JSON):

```shell
juju run demo1/5 list-backups
```


