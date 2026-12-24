#!/usr/bin/env bash
# Runs in the disposable container run.sh starts: builds the app, lays it out as Depfloy does
# (releases/N, current, bin/app), then hands over to check.py.
set -uo pipefail
RT=$1
die() { echo "ABORT $*"; exit 1; }
apt-get update -qq >/dev/null && apt-get install -y -qq python3 procps redis-tools >/dev/null 2>&1 || die "packages"

mkdir -p /srv/app/releases /srv/app/shared/storage /build
APP=/build/app
git init -q "$APP" && cd "$APP" || die "app directory"
if [ "$RT" = go ]; then
  export GOFLAGS=-buildvcs=false
  git fetch -q --depth 1 https://github.com/laravel/go.git 6dd8bd22b9d335e55b190aa16f3271e73c97cd25 && git checkout -q FETCH_HEAD || die "skeleton"
  perl -0pi -e 's#"go.laravel.com/db/postgres"#"go.laravel.com/db/sqlite"#; s#postgres\.Driver#sqlite.Driver#; s#\n\tlaravel "go.laravel.com"\n#\n\tdepfloyqueue "github.com/depfloy/queue-go"\n\tlaravel "go.laravel.com"\n#; s#\treturn laravel.Options\{\n#\treturn laravel.Options{\n\t\tPackages: []laravel.Package{depfloyqueue.New()},\n#' bootstrap/app.go
  cp /in/pool_job.go jobs/jobs.go
  cp /in/pool_dispatch.go commands/pool_dispatch.go
  perl -0pi -e 's#\t&Inspire\{\},\n#\t&Inspire{},\n\t&PoolDispatch{},\n#' commands/commands.go
  go mod edit -require=github.com/depfloy/queue-go@v0.0.0 -replace=github.com/depfloy/queue-go=/in/depfloy-queue-go
  { go mod tidy && go build -o /build/bin .; } >/build/log 2>&1 || { tail -40 /build/log; die "build"; }
  DB=DATABASE_URL=sqlite:storage/database.sqlite
else
  git fetch -q --depth 1 https://github.com/laravel/rust.git 512cd521b257ad16b81d60acba84300e070cf78d && git checkout -q FETCH_HEAD || die "skeleton"
  sed -i 's/features = \["database-postgres", "redis", "sqs"\]/features = ["database-sqlite", "redis"]/' Cargo.toml
  cp -r /in/depfloy-queue-rust /build/layer
  cargo add -q --path /build/layer >/dev/null 2>&1 || die "cargo add"
  perl -0pi -e 's#    Application::configure\(\)\n#    Application::configure()\n        .with_providers(|providers| {\n            providers.add(depfloy_queue::DepfloyQueueServiceProvider);\n        })\n#' src/app.rs
  grep -q DepfloyQueueServiceProvider src/app.rs || die "registration"
  cp /in/pool_job.rs src/pool_job.rs && echo 'pub mod pool_job;' >> src/lib.rs
  cargo build --quiet >/build/log 2>&1 || { tail -40 /build/log; die "build"; }
  cp target/debug/laravel-rust-skeleton /build/bin
  DB=$'DB_CONNECTION=sqlite\nDATABASE_URL=sqlite://storage/database.sqlite?mode=rwc'
fi
echo "built: $RT, $( [ "$RT" = go ] && go version || rustc --version)"

for n in 1 2; do
  rel=/srv/app/releases/$n
  mkdir -p "$rel/bin" && cp /build/bin "$rel/bin/app" && rm -rf "$rel/storage" && ln -s /srv/app/shared/storage "$rel/storage"
  ln -s /srv/app/shared/.env "$rel/.env"
  for d in resources config public; do [ -d "$APP/$d" ] && cp -r "$APP/$d" "$rel/"; done
done
mkdir -p /srv/app/shared/storage/{app,framework,logs}
cat >/srv/app/shared/.env <<ENV
APP_NAME=PoolsE2E
APP_ENV=production
APP_KEY=base64:$(head -c 32 /dev/urandom | base64)
APP_DEBUG=false
LOG_CHANNEL=stderr
$DB
CACHE_STORE=database
SESSION_DRIVER=database
QUEUE_CONNECTION=redis
REDIS_URL=redis://redis:6379
ENV
ln -sfn releases/1 /srv/app/current
cd /srv/app/current
./bin/app migrate --force </dev/null >/build/migrate.log 2>&1 || ./bin/app migrate </dev/null >/build/migrate.log 2>&1 || { tail -20 /build/migrate.log; die "migrate"; }
exec python3 /in/check.py "$RT"
