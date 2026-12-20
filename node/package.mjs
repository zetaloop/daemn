import { execFileSync } from "node:child_process";
import { copyFileSync, mkdirSync, writeFileSync } from "node:fs";
import manifest from "./package.json" with { type: "json" };

const { packages } = JSON.parse(
  execFileSync("cargo", ["metadata", "--locked", "--no-deps", "--format-version", "1"], {
    encoding: "utf8",
  }),
);
const { name, description, keywords, repository, license, type, napi } = manifest;
const { version } = packages.find((pkg) => pkg.name === name);
const pkg = {
  name,
  version,
  description,
  keywords,
  repository,
  license,
  type,
  exports: "./index.js",
  files: ["index.*", "binding.*", "*.node"],
  napi,
};

mkdirSync("dist", { recursive: true });
writeFileSync("dist/package.json", `${JSON.stringify(pkg, null, 2)}\n`);
copyFileSync("../LICENSE", "dist/LICENSE");
copyFileSync("README.md", "dist/README.md");
