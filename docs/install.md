# Installation and Setup

This document covers installation, configuration, and first-run setup.

## Building/Installing

### With Nix

Nix is the recommended way of downloading (and developing!) ncro. You can
install it using Nix flakes using `nix profile add` if on non-nixos or add ncro
as a flake input if you are on NixOS or nix-darwin.

```nix
{
  # Add ncro to your inputs like so:
  inputs.ncro.url = "github:manic-systems/ncro";

  outputs = { /* ... */ };
}
```

Then you can get the package from your flake input, and add it to your packages
to make `ncro` available in your system.

```nix
{inputs, pkgs, ...}: let
  ncroPkg = inputs.ncro.packages.${pkgs.stdenv.hostPlatform.system}.ncro;
in {
  environment.systemPackages = [ncroPkg];
}
```

You can also use the NixOS module as described below in the
[NixOS section](#nixos), or the nix-darwin module in the
[nix-darwin section](#nix-darwin).

If you want to give ncro a try before you switch to it, you may also run it one
time with `nix run`.

```sh
# Run directly from the git repository; will be garbage collected
$ nix run github:manic-systems/ncro  # start the ncro service
```

### Without Nix

[GitHub Releases]: https://github.com/manic-systems/ncro/releases

You can also install ncro on any of your systems _without_ using Nix. New
releases are made when a version gets tagged, and are available under
[GitHub Releases]. To install ncro on your system without Nix, either:

- Download a tagged release from [GitHub Releases] for your platform and place
  the binary in your `$PATH`. Instructions may differ based on your
  distribution, but generally you want to download the built binary from
  releases and put it somewhere like `/usr/bin` or `~/.local/bin` depending on
  your distribution.
- Build and install from source with Cargo:

  ```bash
  cargo install ncro --locked
  ```

Additionally, you may get ncro from source via `cargo install` using
`cargo install --git https://github.com/manic-systems/ncro --locked` or you may check
out to the repository, and use Cargo to build it. You'll need Rust 1.95 or
above. Most distributions should package this version already. You may, of
course, prefer to package the built releases if you'd like.

### Shell Completions

The Nix package installs completions for bash, zsh, fish and nushell, so flags
and config paths complete on TAB with no setup. Elsewhere, ncro prints the
script for your shell when `COMPLETE` names it, as in
`source <(COMPLETE=bash ncro)` or `COMPLETE=fish ncro | source`. Every TAB asks
ncro itself, so the completions always match the installed binary.

## Running Locally

```bash
# Run with default config
$ ncro
```

By default, `ncro` listens on `localhost:8080` and uses
`https://cache.nixos.org` as the primary upstream, so you can usually start it
without writing a config file first.

To use an explicit config file:

```bash
ncro --config /etc/ncro/config.toml
```

You can also point the binary at a config file with `NCRO_CONFIG`.

## Minimal Config

```toml
[server]
listen = "localhost:8080"

[[upstreams]]
url = "https://cache.nixos.org"
priority = 10

[cache]
db_path = "/var/lib/ncro/routes.db"
negative_ttl = "10m"

[logging]
level = "info"
format = "json"
```

`negative_ttl` controls how long failed lookups are cached before ncro tries the
upstreams again.

## Production Setup

In production, it is worth keeping the SQLite database on persistent storage,
making sure the service can write to it, and starting with a small upstream set
before you add more caches. A short TTL is useful while upstream performance is
changing; a longer one reduces churn once things are stable.

- keep `cache.db_path` on persistent storage
- ensure the service can write to the SQLite file
- set `listen` to the interface clients can reach
- start with one or two upstreams before adding more
- keep `ttl` reasonably short if upstream performance changes often

The server also uses `cache_priority` when it needs to order cache-backed
responses, so keep that at a positive value unless you have a specific reason to
change it.

## NixOS

```nix
{
  services.ncro = {
    enable = true;
    port = 8081;
    openFirewall = true;
    settings = {
      # Listen on all interfaces so other machines can reach the proxy.
      # The default is localhost.
      server.listen = ":8081";
      upstreams = [
        {
          url = "https://cache.nixos.org";
          priority = 10;
          public_key = "cache.nixos.org-1:6NCHdD59X431o0gWypbMrAURkbJ16ZPMQFGspcDShjY=";
        }
      ];
    };
  };

  nix.settings.substituters = [ "http://localhost:8081" ];
}
```

`port` and `meshPort` are the short way to move ncro off its defaults of 8080
and 7946. The HTTP listener binds `localhost`, meaning both `127.0.0.1` and
`::1`, unless `settings.server.listen` says otherwise. Reach for
`settings.server.listen` or `settings.mesh.bind_addr` when you need to pin the
bind address too, since those carry an address as well as a port and override
the port options.

`openFirewall` opens whichever ports the listeners actually landed on. It adds
the mesh port only when mesh is enabled, and skips any listener bound to
loopback, since nothing outside the machine can reach one anyway.

Settings use the TOML field names, and anything left out keeps ncro's own
default. Every generated file, including each named instance's, is checked with
`ncro --check` at build time, so a misspelt key or an out-of-range value fails
the build rather than the running service. The check is skipped when
cross-compiling.

By default, the module appends every non-empty
`services.ncro.settings.upstreams.*.public_key` value to
`nix.settings.trusted-public-keys`. If you're managing those keys separately,
you may set `services.ncro.addUpstreamPublicKeys` to false. The option defaults
to true.

### Multiple instances

To serve different caches from one machine, declare named instances. The module
starts the `ncro@.service` template as `ncro@<name>.service` and gives it an
isolated `/var/lib/ncro-<name>` state directory for each one. Every instance
needs a listen address no other instance uses, given either as `port` or as
`settings.server.listen`, and the same goes for the mesh port once more than one
instance enables mesh:

```nix
services.ncro = {
  enable = true;
  instances = {
    public = {
      port = 8081;
      settings.upstreams = [{ url = "https://cache.nixos.org"; }];
    };

    internal.settings = {
      server.listen = "127.0.0.1:8082";
      upstreams = [{ url = "https://cache.internal.example"; }];
    };
  };
};
```

Declaring any named instance drops the compatibility `ncro.service`. Each
instance carries its own `port`, `meshPort`, and `openFirewall`, while the
top-level `openFirewall` covers all of them at once. Set `socketActivation` on
an instance to give it a matching socket unit.

### Discovery

If you enable discovery or mesh, those settings live in the same `settings`
block. Discovery is useful when you want ncro to learn peers from the local
network; mesh is the signed gossip path for sharing route decisions between
trusted nodes.

For discovery, the relevant fields are `enabled`, `service_name`, `domain`, and
`discovery_time`. The default service name is `_nix-serve._tcp`, and the domain
defaults to `local`. For mesh, `mesh.private_key` may point at a persisted
ed25519 key file. If you leave it empty, ncro creates an ephemeral identity on
startup. Peer public keys must be hex-encoded ed25519 keys.

## nix-darwin

The flake also exports `darwinModules.ncro` for aarch64-darwin. It runs ncro as
a launchd daemon under a dedicated `_ncro` user, with state in `/var/lib/ncro`
and logs in `/var/lib/ncro/ncro.log`. Instances and socket activation are not
available.

```nix
{inputs, lib, ...}: {
  imports = [inputs.ncro.darwinModules.default];

  services.ncro = {
    enable = true;
    settings = {
      server.listen = "127.0.0.1:8080";
      upstreams = [
        {
          url = "https://cache.nixos.org";
          public_key = "cache.nixos.org-1:6NCHdD59X431o0gWypbMrAURkbJ16ZPMQFGspcDShjY=";
        }
      ];
    };
  };

  # As on NixOS, ncro should be the only substituter.
  nix.settings.substituters = lib.mkForce ["http://localhost:8080"];
}
```

The module adds upstream public keys to `nix.settings.trusted-public-keys`,
which requires nix-darwin to manage Nix (ensure you've set `nix.enable` to `true`).

Unlike on NixOS, `services.ncro.netrcFile` is read directly by the `_ncro` user,
so the file must be readable by `_ncro`. A root-only file such as
`/etc/nix/netrc` keeps ncro from starting.

Nothing rotates `/var/lib/ncro/ncro.log`, and at the default `info` level ncro
logs every narinfo lookup. On a busy machine, set
`services.ncro.settings.logging.level = "warn"` to keep the file small.

## Systemd

If you are on Linux without NixOS, a small Systemd unit is usually enough to get started:

```ini
[Unit]
Description=Nix Cache Route Optimizer

[Service]
ExecStart=/path/to/ncro --config /etc/ncro/config.toml
DynamicUser=true
StateDirectory=ncro
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

Alternative init systems are _technically_ not supported, but ncro does not
inherently depend on Systemd. If you're using another init system (like Finit on
something like Finix, or Runit on something like MicrOS) simply adapt the
service to your system. The important part is running with `--config` and
optional environment overrides.

## Client Configuration

Point a Nix client at ncro like this:

```bash
nix-shell -p hello \
  --substituters http://localhost:8080 \
  --extra-trusted-public-keys cache.nixos.org-1:6NCHdD59X431o0gWypbMrAURkbJ16ZPMQFGspcDShjY=
```

> [!TIP]
> For persistent setup, add the URL to `nix.settings.substituters` and add every
> upstream cache signing key to `nix.settings.trusted-public-keys`. The NixOS
> module does this for configured `public_key` and `public_keys` values unless
> `services.ncro.addUpstreamPublicKeys` is disabled.
>
> When `ncro` is your sole local substituter and fronts upstreams with mixed
> compressed formats (such as `.nar.xz` and `.nar.zst`), consider setting
> `nix.settings.narinfo-cache-positive-ttl = 0` (or matching `cache.ttl`) so Nix
> does not pin a stale compressed `URL:` extension for its 30-day default after
> upstream routes change.

## Verification

After installation, a quick health check and metrics scrape are usually enough
to confirm that the service is alive and talking to upstreams:

```bash
# Check health endpoint
$ curl http://localhost:8080/health

# Check metrics endpoint
$ curl http://localhost:8080/metrics
```

If health looks wrong, the usual places to check are the upstream URLs, local
DNS, firewall rules, and the `db_path` location.

If ncro is running but clients still miss it, check that the substituter URL is
present in the client configuration and that the proxy port is reachable.
