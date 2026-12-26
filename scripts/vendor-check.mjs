#!/usr/bin/env node

import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import path from "node:path";
import {
  expandManifestAsset,
  listFiles,
  manifestPath,
  readManifest,
  rootDir,
  vendorDir,
} from "./vendor-sync.mjs";

const fail = (message) => {
  console.error(`vendor:check: ${message}`);
  process.exit(1);
};

const main = async () => {
  const assets = await readManifest({ onError: fail });
  const failures = [];
  const managedDestinationPaths = new Set();

  for (const asset of assets) {
    const filePairs = await expandManifestAsset(asset, {
      onMissingField: () => failures.push("manifest contains an asset missing package/source/destination"),
      onMissingSource: (rel) => failures.push(`missing source: ${rel}`),
      onUnsafeDestination: fail,
    });

    for (const { sourceFile, destinationFile } of filePairs) {
      managedDestinationPaths.add(destinationFile);

      if (!existsSync(destinationFile)) {
        failures.push(`missing vendored file: ${path.relative(rootDir, destinationFile)}`);
        continue;
      }

      const [sourceBuffer, destinationBuffer] = await Promise.all([
        readFile(sourceFile),
        readFile(destinationFile),
      ]);

      if (!sourceBuffer.equals(destinationBuffer)) {
        failures.push(`out of sync: ${path.relative(rootDir, destinationFile)}`);
      }
    }
  }

  const vendorFiles = await listFiles(vendorDir);
  for (const fullPath of vendorFiles) {
    if (fullPath === manifestPath) continue;
    if (!managedDestinationPaths.has(fullPath)) {
      failures.push(`unmanaged vendor file: ${path.relative(rootDir, fullPath)}`);
    }
  }

  if (failures.length > 0) {
    console.error("vendor:check: failed:");
    for (const failure of failures) {
      console.error(`- ${failure}`);
    }
    console.error("run `npm run vendor:sync` to repair managed files.");
    process.exit(1);
  }

  console.log(`vendor:check: OK (${assets.length} managed files)`);
};

main().catch((error) => {
  fail(error.message);
});
