{
  pkgs,
  self,
}: let
  package = (builtins.fromTOML (builtins.readFile ../../Cargo.toml)).workspace.package;
  defaultAgent = "ncro/${package.version} (+${package.repository})";
  customAgent = "test-proxy/1.0 (custom)";
  upstreams = [{url = "http://127.0.0.1:8080";}];
in
  pkgs.testers.runNixOSTest {
    name = "ncro-user-agent";

    nodes.machine = {
      imports = [self.nixosModules.ncro];
      virtualisation.memorySize = 512;

      services.nginx = {
        enable = true;
        commonHttpConfig = ''
          log_format upstream_agent '$uri $http_user_agent';
          access_log /var/log/nginx/agents.log upstream_agent;
        '';
        virtualHosts.cache = {
          listen = [
            {
              addr = "127.0.0.1";
              port = 8080;
            }
          ];
          locations."/nix-cache-info".return = "200 'StoreDir: /nix/store'";
          locations."/".return = "404";
        };
      };

      services.ncro = {
        enable = true;
        instances = {
          default.settings = {
            inherit upstreams;
            server.listen = "127.0.0.1:8081";
          };
          custom.settings = {
            inherit upstreams;
            server.listen = "127.0.0.1:8082";
            server.user_agent = customAgent;
          };
        };
      };
    };

    testScript = ''
      machine.start()
      machine.wait_for_unit("nginx.service")

      def check_agent(instance, port, path, expected):
          machine.wait_for_unit(f"ncro@{instance}.service")
          machine.succeed(f"curl -sS -o /dev/null http://127.0.0.1:{port}/{path}")
          machine.succeed(f"grep -Fx '/{path} {expected}' /var/log/nginx/agents.log")

      with subtest("default User-Agent includes the version and repository"):
          check_agent("default", 8081, "0" * 32 + ".narinfo", "${defaultAgent}")

      with subtest("configured User-Agent replaces the default"):
          check_agent("custom", 8082, "1" * 32 + ".narinfo", "${customAgent}")
    '';
  }
