#!/usr/bin/env node

import { existsSync, realpathSync } from "node:fs";
import { mkdir, readdir, readFile, rename, rm, stat, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
export const rootDir = path.resolve(__dirname, "..");
export const vendorDir = path.join(rootDir, "web/static/vendor");
export const manifestPath = path.join(vendorDir, "vendor.manifest.json");
const allowMissingManifest = process.argv.includes("--allow-missing-manifest");

const fail = (message) => {
  console.error(`vendor:sync: ${message}`);
  process.exit(1);
};

export const ensureSafeDestination = (destination, onError = fail) => {
  const resolved = path.resolve(rootDir, destination);
  if (!resolved.startsWith(`${vendorDir}${path.sep}`)) {
    onError(`destination must stay under web/static/vendor: ${destination}`);
  }
  return resolved;
};

const readBufferIfExists = async (filePath) => {
  try {
    return await readFile(filePath);
  } catch (error) {
    if (error && error.code === "ENOENT") {
      return null;
    }
    throw error;
  }
};

export const listFiles = async (directoryPath) => {
  const entries = await readdir(directoryPath, { withFileTypes: true });
  const files = [];

  for (const entry of entries) {
    const fullPath = path.join(directoryPath, entry.name);

    if (entry.isDirectory()) {
      files.push(...await listFiles(fullPath));
      continue;
    }

    if (entry.isFile()) {
      files.push(fullPath);
    }
  }

  return files;
};

const pruneEmptyVendorDirs = async (directoryPath) => {
  const entries = await readdir(directoryPath, { withFileTypes: true });

  for (const entry of entries) {
    if (!entry.isDirectory()) continue;

    const fullPath = path.join(directoryPath, entry.name);
    await pruneEmptyVendorDirs(fullPath);

    const remainingEntries = await readdir(fullPath, { withFileTypes: true });
    if (remainingEntries.length === 0) {
      await rm(fullPath, { recursive: true, force: true });
    }
  }
};

const writeFileAtomic = async (destinationPath, buffer) => {
  const destinationDir = path.dirname(destinationPath);
  const tempPath = path.join(
    destinationDir,
    `.${path.basename(destinationPath)}.tmp-${process.pid}-${Date.now()}`,
  );

  try {
    await writeFile(tempPath, buffer);
    await rename(tempPath, destinationPath);
  } catch (error) {
    await rm(tempPath, { force: true }).catch(() => {});
    throw error;
  }
};

export const readManifest = async ({ allowMissing = false, onError = fail } = {}) => {
  if (!existsSync(manifestPath)) {
    if (allowMissing) {
      console.warn(`vendor:sync: skipping (manifest not found at ${manifestPath})`);
      process.exit(0);
    }
    onError(`manifest not found at ${manifestPath}`);
  }

  let raw;
  try {
    raw = await readFile(manifestPath, "utf8");
  } catch (error) {
    onError(`cannot read manifest: ${error.message}`);
  }

  let manifest;
  try {
    manifest = JSON.parse(raw);
  } catch (error) {
    onError(`invalid manifest JSON: ${error.message}`);
  }

  if (!Array.isArray(manifest.assets) || manifest.assets.length === 0) {
    onError("manifest must contain a non-empty assets array");
  }

  return manifest.assets;
};

export const expandManifestAsset = async (asset, { onMissingField, onMissingSource, onUnsafeDestination }) => {
  const packageName = String(asset.package || "").trim();
  const sourceRel = String(asset.source || "").trim();
  const destinationRel = String(asset.destination || "").trim();
  if (!packageName || !sourceRel || !destinationRel) {
    onMissingField();
    return [];
  }

  const sourcePath = path.join(rootDir, "node_modules", packageName, sourceRel);
  const destinationPath = ensureSafeDestination(destinationRel, onUnsafeDestination);

  let sourceStat;
  try {
    sourceStat = await stat(sourcePath);
  } catch (error) {
    if (error && error.code === "ENOENT") {
      onMissingSource(path.relative(rootDir, sourcePath));
      return [];
    }
    throw error;
  }

  const sourceFiles = sourceStat.isDirectory()
    ? await listFiles(sourcePath)
    : [sourcePath];
  if (sourceFiles.length === 0) {
    onMissingSource(path.relative(rootDir, sourcePath));
    return [];
  }

  return sourceFiles.map((sourceFile) => ({
    sourceFile,
    destinationFile: sourceStat.isDirectory()
      ? path.join(destinationPath, path.relative(sourcePath, sourceFile))
      : destinationPath,
  }));
};

const pruneUnmanaged = async (managedDestinationPaths) => {
  const files = await listFiles(vendorDir);
  const removed = [];

  for (const fullPath of files) {
    if (fullPath === manifestPath) continue;
    if (managedDestinationPaths.has(fullPath)) continue;

    await rm(fullPath);
    removed.push(path.relative(rootDir, fullPath));
  }

  await pruneEmptyVendorDirs(vendorDir);

  return removed;
};

const main = async () => {
  const assets = await readManifest({ allowMissing: allowMissingManifest, onError: fail });
  const managedDestinationPaths = new Set();
  let changedCount = 0;
  let unchangedCount = 0;

  for (const asset of assets) {
    const filePairs = await expandManifestAsset(asset, {
      onMissingField: () => fail("each manifest asset must include package, source, and destination"),
      onMissingSource: (rel) => fail(`source file not found: ${rel}`),
      onUnsafeDestination: fail,
    });

    for (const { sourceFile, destinationFile } of filePairs) {
      managedDestinationPaths.add(destinationFile);

      const sourceBuffer = await readBufferIfExists(sourceFile);
      if (!sourceBuffer) {
        fail(`source file not found: ${path.relative(rootDir, sourceFile)}`);
      }

      const destinationBuffer = await readBufferIfExists(destinationFile);
      const sameContent =
        destinationBuffer !== null && sourceBuffer.equals(destinationBuffer);

      if (sameContent) {
        unchangedCount += 1;
        continue;
      }

      await mkdir(path.dirname(destinationFile), { recursive: true });
      await writeFileAtomic(destinationFile, sourceBuffer);
      changedCount += 1;
    }
  }

  const removed = await pruneUnmanaged(managedDestinationPaths);
  const removedCount = removed.length;

  console.log(
    `vendor:sync: ${changedCount} updated, ${unchangedCount} unchanged, ${removedCount} removed`,
  );
  for (const removedPath of removed) {
    console.log(`vendor:sync: removed ${removedPath}`);
  }
};

if (process.argv[1] && realpathSync(process.argv[1]) === realpathSync(__filename)) {
  main().catch((error) => {
    fail(error.message);
  });
}
