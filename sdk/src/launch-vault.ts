import { spawnSync } from "node:child_process";
import { existsSync } from "node:fs";

// Tokens and temporary approval verifiers go over stdin, never argv, stdout of
// the CLI, a project file or a plaintext fallback in the user's home directory.
export interface Vault {
  get(account: string): string | undefined;
  put(account: string, value: string): void;
  remove(account: string): void;
}

const service = "dev.andromedus.cli";
const unavailable =
  "Unlock your OS credential store (Keychain, Secret Service or Windows DPAPI). For CI use a scoped ANDROMEDUS_DEPLOY_TOKEN.";
export function systemVault(): Vault {
  function run(operation: "get" | "put" | "remove", account: string, value?: string): string | undefined {
    if (!/^[a-f0-9]{64}$/.test(account) || (value !== undefined && !/^[a-zA-Z0-9_-]{43,128}$/.test(value)))
      throw Error(unavailable);
    let file: string, args: string[], input: string | undefined;
    if (process.platform === "darwin") {
      file = "/usr/bin/security";
      // Interactive mode keeps the password out of the process list.
      if (operation === "put") {
        args = ["-i"];
        input = `add-generic-password -U -s ${service} -a ${account} -w ${value}\n`;
      } else {
        args = [
          operation === "get" ? "find-generic-password" : "delete-generic-password",
          "-s",
          service,
          "-a",
          account,
        ];
        if (operation === "get") args.push("-w");
      }
    } else if (process.platform === "linux") {
      file = "/usr/bin/secret-tool";
      args =
        operation === "put" ? ["store", "--label=Andromedus CLI"] : [operation === "get" ? "lookup" : "clear"];
      args.push("service", service, "account", account);
      input = value;
    } else if (process.platform === "win32") {
      file = process.env.SystemRoot + "\\System32\\WindowsPowerShell\\v1.0\\powershell.exe";
      // ConvertFrom-SecureString without a supplied key uses Windows DPAPI.
      const script = `$ErrorActionPreference='Stop'
      $dir=Join-Path ([Environment]::GetFolderPath('LocalApplicationData')) 'Andromedus'
      $path=Join-Path $dir '${account}'
      if ('${operation}' -eq 'put') {
        [void][IO.Directory]::CreateDirectory($dir)
        $secret=ConvertTo-SecureString ([Console]::In.ReadToEnd()) -AsPlainText -Force
        [IO.File]::WriteAllText($path,(ConvertFrom-SecureString $secret))
      } elseif (Test-Path -LiteralPath $path) {
        if ('${operation}' -eq 'remove') { Remove-Item -LiteralPath $path }
        else {
          $secret=ConvertTo-SecureString ([IO.File]::ReadAllText($path))
          [Console]::Write((New-Object System.Net.NetworkCredential('', $secret)).Password)
        }
      }`;
      args = ["-NoProfile", "-NonInteractive", "-Command", script];
      input = value;
    } else throw Error(unavailable);
    if (!existsSync(file)) throw Error(unavailable);
    const result = spawnSync(file, args, {
      input: input ?? "",
      encoding: "utf8",
      timeout: 30000,
      windowsHide: true,
    });
    if (result.status !== 0) {
      if (
        operation !== "put" &&
        ((process.platform === "darwin" && result.status === 44) ||
          (process.platform === "linux" && result.status === 1 && !result.stderr))
      )
        return;
      throw Error(unavailable);
    }
    if (operation === "get") return result.stdout.trim() || undefined;
  }
  return {
    get: (account) => run("get", account),
    put: (account, value) => {
      run("put", account, value);
      if (run("get", account) !== value) throw Error(unavailable);
    },
    remove: (account) => {
      run("remove", account);
    },
  };
}
