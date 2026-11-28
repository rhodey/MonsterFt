{
  description = "MonsterFt Node runtime with pinned SQLite page and session support";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/332be32d7d0c4a8958a51915e145e99171b16107";

  outputs = { self, nixpkgs }:
    let
      systems = [ "aarch64-darwin" "aarch64-linux" "x86_64-linux" ];
      forAllSystems = nixpkgs.lib.genAttrs systems;
      runtimeFor = system:
        let
          pkgs = import nixpkgs { inherit system; };
          sqlite = pkgs.sqlite.overrideAttrs (old: {
            # Nixpkgs already enables SESSION and PREUPDATE_HOOK.
            env = old.env // {
              NIX_CFLAGS_COMPILE = old.env.NIX_CFLAGS_COMPILE + " -DSQLITE_ENABLE_DBPAGE_VTAB";
            };
            doCheck = false;
          });
          original = pkgs.nodejs-slim_26;
          # Unlike upstream's downloaded Node binary, Nixpkgs Node links SQLite
          # dynamically. Rewrite its store reference without recompiling V8.
          nodeSlim = (pkgs.replaceDirectDependencies {
            drv = original;
            replacements = [{ oldDependency = pkgs.sqlite.out; newDependency = sqlite.out; }];
          }).overrideAttrs (old: {
            nativeBuildInputs = old.nativeBuildInputs
              ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isDarwin [ pkgs.darwin.sigtool ];
            buildCommand = old.buildCommand + pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isDarwin ''
              codesign --force --sign - \
                --preserve-metadata=identifier,entitlements,flags "$out/bin/node"
            '';
          });
          npm = pkgs.replaceDirectDependencies {
            drv = original.npm;
            replacements = [{ oldDependency = original; newDependency = nodeSlim; }];
          };
          node = pkgs.symlinkJoin {
            name = "monsterft-nodejs-${original.version}";
            paths = [ nodeSlim npm ];
            meta = original.meta;
            postBuild = ''
              "$out/bin/node" ${./nix/test-runtime.mjs}
            '';
          };
        in { inherit pkgs node; };
    in {
      packages = forAllSystems (system:
        let runtime = runtimeFor system;
        in { default = runtime.node; nodejs = runtime.node; });
      devShells = forAllSystems (system:
        let inherit (runtimeFor system) pkgs node;
        in {
          default = pkgs.mkShell {
            packages = [ node pkgs.python3 pkgs.pkg-config pkgs.stdenv.cc ];
          };
        });
      checks = forAllSystems (system:
        let inherit (runtimeFor system) pkgs node;
        in {
          runtime = pkgs.runCommand "monsterft-node-runtime-check" { } ''
            ${node}/bin/node ${./nix/test-runtime.mjs}
            touch "$out"
          '';
        });
    };
}
