{ pkgs, ... }:
{
  runtimeInputs = [
    pkgs.actionlint
    pkgs.ast-grep
    pkgs.nixfmt
    pkgs.ruff
    pkgs.rustfmt
    pkgs.shellcheck
  ];
  settings = {
    excludes = [
      "target/*"
      "result/*"
    ];
    formatter = {
      actionlint = {
        command = "actionlint";
        includes = [
          ".github/workflows/*.yml"
          ".github/workflows/*.yaml"
        ];
      };
      ast-grep = {
        command = "ast-grep";
        options = [ "scan" ];
        includes = [ "*.rs" ];
      };
      max-lines = {
        command = pkgs.runtimeShell;
        options = [ "${./max-lines.sh}" ];
        includes = [
          "*.rs"
          "*.nix"
        ];
      };
      nixfmt = {
        command = "nixfmt";
        includes = [ "*.nix" ];
      };
      ruff-check = {
        command = "ruff";
        options = [
          "check"
          "--fix"
        ];
        includes = [ "*.py" ];
      };
      ruff-format = {
        command = "ruff";
        options = [ "format" ];
        includes = [ "*.py" ];
      };
      rustfmt = {
        command = "rustfmt";
        options = [
          "--config"
          "skip_children=true"
          "--edition"
          "2024"
        ];
        includes = [ "*.rs" ];
      };
      shellcheck = {
        command = "shellcheck";
        includes = [ "*.sh" ];
      };
    };
  };
}
