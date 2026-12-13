import fs from "node:fs";
import path from "node:path";
import {
  DEFAULT_SITE_DESCRIPTION,
  extractPageDescription,
  getRoutePath,
} from "./og.mjs";

const REPO_GITHUB_URL = "https://github.com/monad-xyz/monte";

function toPosixPath(p) {
  return p.split(path.sep).join("/");
}

/**
 * Mirrors VitePress rewrites in config.mts:
 *   "README.md" -> "index.md"
 *   "(.*)/README.md" -> "(.*)/index.md"
 */
function rewriteRelativePath(relPath) {
  const normalized = toPosixPath(relPath);
  if (normalized === "README.md") {
    return "index.md";
  }
  if (normalized.endsWith("/README.md")) {
    return `${normalized.slice(0, -"README.md".length)}index.md`;
  }
  return normalized;
}

function collectMarkdownFiles(dir, baseDir = dir) {
  const results = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === "public" && dir === baseDir) {
      continue;
    }
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...collectMarkdownFiles(fullPath, baseDir));
    } else if (entry.isFile() && entry.name.endsWith(".md")) {
      const sourceRel = toPosixPath(path.relative(baseDir, fullPath));
      const relativePath = rewriteRelativePath(sourceRel);
      results.push({ fullPath, relativePath });
    }
  }
  return results;
}

function stripFrontmatter(markdown) {
  return markdown.replace(/^---\r?\n[\s\S]*?\r?\n---\r?\n?/, "");
}

function parseFrontmatterField(markdown, field) {
  const match = markdown.match(/^---\r?\n([\s\S]*?)\r?\n---/);
  if (!match) return null;
  const lineRe = new RegExp(`^${field}:\\s*(.+)$`, "m");
  const fieldMatch = match[1].match(lineRe);
  if (!fieldMatch) return null;
  return fieldMatch[1].trim().replace(/^["']|["']$/g, "");
}

function extractTitle(markdown, relativePath) {
  const fmTitle = parseFrontmatterField(markdown, "title");
  if (fmTitle) return fmTitle;

  const body = stripFrontmatter(markdown);
  const h1Match = body.match(/^#\s+(.+)$/m);
  if (h1Match) {
    return h1Match[1]
      .replace(/`([^`]+)`/g, "$1")
      .replace(/\[([^\]]+)\]\([^)]+\)/g, "$1")
      .trim();
  }

  if (relativePath === "index.md") {
    return "monte Documentation Overview";
  }

  const base = path.basename(relativePath, ".md");
  const dir = path.basename(path.dirname(relativePath));
  const name = base === "index" && dir && dir !== "." ? dir : base;
  return name.replace(/[-_]+/g, " ");
}

/**
 * Convert a sidebar link (e.g. "/", "/quickstart", "/concepts/actors/")
 * into the corresponding rewritten relativePath (e.g. "index.md", "quickstart.md",
 * "concepts/actors/index.md").
 */
function sidebarLinkToRelativePath(link) {
  if (!link || link.startsWith("/demo/") || /^https?:\/\//i.test(link)) {
    return null;
  }
  const clean = link.replace(/^\/+/, "").replace(/[?#].*$/, "");
  if (!clean) {
    return "index.md";
  }
  if (clean.endsWith("/")) {
    return `${clean}index.md`;
  }
  return clean.endsWith(".md") ? clean : `${clean}.md`;
}

function flattenSidebarLinks(items, out = []) {
  for (const item of items || []) {
    if (item.link) {
      const rel = sidebarLinkToRelativePath(item.link);
      if (rel) out.push(rel);
    }
    if (item.items) {
      flattenSidebarLinks(item.items, out);
    }
  }
  return out;
}

function inferExtraSection(relativePath) {
  if (relativePath.startsWith("venues/market-data/")) {
    return "Market Data Venues";
  }
  if (relativePath.startsWith("venues/order-entry/")) {
    return "Order Entry Venues";
  }
  if (relativePath.startsWith("venues/")) {
    return "Venues";
  }
  if (relativePath.startsWith("signals/")) {
    return "Signals";
  }
  if (relativePath.startsWith("concepts/")) {
    return "Deep Concepts";
  }
  if (relativePath.startsWith("core-workflow/live-viewer/")) {
    return "Production & Operations";
  }
  if (relativePath.startsWith("core-workflow/")) {
    return "Research Workflow";
  }
  if (relativePath.startsWith("operations/")) {
    return "Production & Operations";
  }
  if (
    relativePath.startsWith("architecture/") ||
    relativePath.startsWith("reference/") ||
    relativePath.startsWith("checklists/") ||
    relativePath.startsWith("analysis/")
  ) {
    return "Internals & Reference";
  }
  if (relativePath.startsWith("recipes/")) {
    return "Recipes";
  }
  return "Optional";
}

function buildOrderedSections(pagesByRel, sidebar) {
  const sections = [];
  const sectionMap = new Map();
  const seen = new Set();

  const ensureSection = (name) => {
    let list = sectionMap.get(name);
    if (!list) {
      list = [];
      sectionMap.set(name, list);
      sections.push({ name, pages: list });
    }
    return list;
  };

  const addPageToSection = (sectionName, rel) => {
    if (seen.has(rel)) return;
    const page = pagesByRel.get(rel);
    if (!page) return;
    seen.add(rel);
    ensureSection(sectionName).push(page);
  };

  const promotedGroups = new Map([
    ["Market Data by Venue", "Market Data Venues"],
    ["Order Entry by Venue", "Order Entry Venues"],
  ]);

  for (const group of sidebar || []) {
    if (group.link) {
      const rel = sidebarLinkToRelativePath(group.link);
      if (rel) {
        addPageToSection(group.text, rel);
      }
    }
    // Promote large nested groups into their own top-level sections
    // so llms.txt stays easy to scan.
    for (const item of group.items || []) {
      const promotedSection = item.items ? promotedGroups.get(item.text) : null;
      const sectionName = promotedSection || group.text;
      const links = flattenSidebarLinks([item]);
      for (const rel of links) {
        addPageToSection(sectionName, rel);
      }
    }
  }

  // Add all remaining documentation pages not explicitly listed in the sidebar,
  // sorted deterministically by relative path.
  const remaining = [...pagesByRel.keys()]
    .filter((rel) => !seen.has(rel))
    .sort();
  for (const rel of remaining) {
    addPageToSection(inferExtraSection(rel), rel);
  }

  return sections.filter((section) => section.pages.length > 0);
}

/**
 * Generates llms.txt, llms-full.txt, and raw .md files in outDir.
 */
export function generateLlmsFiles({ srcDir, outDir, siteUrl, sidebar }) {
  const files = collectMarkdownFiles(srcDir);
  const pagesByRel = new Map();

  for (const { fullPath, relativePath } of files) {
    const markdown = fs.readFileSync(fullPath, "utf8");
    const title = extractTitle(markdown, relativePath);
    const fmDescription = parseFrontmatterField(markdown, "description");
    const description =
      fmDescription ||
      extractPageDescription(markdown, DEFAULT_SITE_DESCRIPTION);
    const routePath = getRoutePath(relativePath);

    pagesByRel.set(relativePath, {
      relativePath,
      routePath,
      title,
      description,
      markdown,
    });

    // Emit the raw markdown file alongside the built HTML so .md URLs in
    // llms.txt resolve directly on the deployed site.
    const destPath = path.join(outDir, relativePath);
    fs.mkdirSync(path.dirname(destPath), { recursive: true });
    fs.writeFileSync(destPath, markdown, "utf8");
  }

  const sections = buildOrderedSections(pagesByRel, sidebar);

  const indexLines = [
    "# monte",
    "",
    `> ${DEFAULT_SITE_DESCRIPTION}`,
    "",
    "One code path from tick replay to live trading: signal sampling, strategy simulation, shadow live, and live execution all run the same Rust packet loop, `MarketDataEngine`, `SignalGraph`, and `StrategyEngine`. Python builds deterministic JSON configurations, runs research and model fitting, and analyzes post-trade results.",
    "",
    `- Repository: ${REPO_GITHUB_URL}`,
    `- Full documentation bundle: ${siteUrl}/llms-full.txt`,
    `- Interactive Signal Viewer Demo: ${siteUrl}/demo/signal-viewer/`,
    `- Interactive LiveViewer Demo: ${siteUrl}/demo/live-viewer/`,
    "",
  ];

  const fullParts = [
    "# monte — Full Documentation",
    "",
    `> ${DEFAULT_SITE_DESCRIPTION}`,
    "",
    `Source: ${siteUrl} | Repository: ${REPO_GITHUB_URL}`,
    "",
  ];

  for (const section of sections) {
    indexLines.push(`## ${section.name}`, "");
    for (const page of section.pages) {
      const mdUrl = `${siteUrl}/${page.relativePath}`;
      const suffix = page.description ? `: ${page.description}` : "";
      indexLines.push(`- [${page.title}](${mdUrl})${suffix}`);

      const body = stripFrontmatter(page.markdown).trim();
      fullParts.push(
        "---",
        "",
        `<!-- Source: ${siteUrl}${page.routePath} (${mdUrl}) -->`,
        "",
        body,
        ""
      );
    }
    indexLines.push("");
  }

  const llmsTxt = `${indexLines.join("\n").trimEnd()}\n`;
  const llmsFullTxt = `${fullParts.join("\n").trimEnd()}\n`;

  fs.writeFileSync(path.join(outDir, "llms.txt"), llmsTxt, "utf8");
  fs.writeFileSync(path.join(outDir, "llms-full.txt"), llmsFullTxt, "utf8");

  return {
    pageCount: pagesByRel.size,
    llmsBytes: Buffer.byteLength(llmsTxt, "utf8"),
    fullBytes: Buffer.byteLength(llmsFullTxt, "utf8"),
  };
}
