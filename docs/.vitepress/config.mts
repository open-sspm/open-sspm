import {defineConfig} from "vitepress";

const repoName = process.env.GITHUB_REPOSITORY?.split("/")[1];
const ciBase = repoName ? `/${repoName}/` : "/";
const docsBase = process.env.DOCS_BASE?.trim();
const base = docsBase == null
  ? (process.env.GITHUB_ACTIONS === "true" ? ciBase : "/")
  : (docsBase === "" || docsBase === "/" ? "/" : (docsBase.endsWith("/") ? docsBase : `${docsBase}/`));

const connectors = [
  {text: "Overview", link: "/config/connectors/"},
  {text: "Okta", link: "/config/connectors/okta"},
  {text: "Google Workspace", link: "/config/connectors/google-workspace"},
  {text: "Microsoft Entra ID", link: "/config/connectors/entra"},
  {text: "GitHub", link: "/config/connectors/github"},
  {text: "Datadog", link: "/config/connectors/datadog"},
  {text: "AWS Identity Center", link: "/config/connectors/aws"},
  {text: "Vault", link: "/config/connectors/vault"},
];

export default defineConfig({
  title: "Open-SSPM",
  description: "Documentation for deploying, configuring, and operating Open-SSPM - the open-source IAM and SaaS governance platform.",
  lang: "en-US",
  lastUpdated: true,
  cleanUrls: true,
  head: [
    ["link", {rel: "icon", href: "/shield.png", type: "image/png"}],
  ],
  base,
  markdown: {
    config(md) {
      // Suggest breaks between parts of a setting without changing its anchor or copied text.
      for (const kind of ["text", "code_inline"]) {
        const render = md.renderer.rules[kind]!;
        md.renderer.rules[kind] = (...args) => {
          const [tokens, i] = args;
          const name = tokens[i].content;
          const html = render(...args);
          return /^[A-Z][A-Z0-9]*(_[A-Z0-9]+)+$/.test(name)
            ? html.replace(name, name.replaceAll("_", "_<wbr>"))
            : html;
        };
      }

      // Keep each value with its column heading when the row stacks on phones.
      md.core.ruler.after("inline", "table-labels", ({ tokens }) => {
        let headings: string[] = [];
        let column = 0;
        tokens.forEach((token, i) => {
          if (token.type === "thead_open") headings = [];
          if (token.type === "th_open") headings.push(tokens[i + 1].content);
          if (token.type === "tr_open") column = 0;
          if (token.type === "td_open") token.attrSet("data-label", headings[column++] ?? "");
        });
      });
    },
  },
  themeConfig: {
    siteTitle: false,
    logo: {
      light: "/logo.svg",
      dark: "/logo-dark.svg",
    },
    nav: [
      {text: "Installation", link: "/install/"},
      {text: "Configuration", link: "/config/"},
      {text: "Architecture", link: "/architecture/"},
      {text: "Connectors", link: "/config/connectors/"},
      {text: "Running", link: "/run/"},
    ],
    sidebar: {
      "/": [
        {
          text: "Getting Started",
          items: [
            {text: "Introduction", link: "/"},
            {text: "Quick Start", link: "/#quick-start"},
            {text: "Live Demo", link: "/#live-demo"},
          ],
        },
      ],
      "/install/": [
        {
          text: "Installation",
          items: [
            {text: "Overview", link: "/install/"},
            {text: "Local setup with Docker Postgres", link: "/install/docker"},
            {text: "Kubernetes (Helm)", link: "/install/kubernetes"},
          ],
        },
        {
          text: "Prerequisites",
          items: [
            {text: "Database Setup", link: "/config/database"},
            {text: "Connector Secret Key", link: "/install/#generate-a-connector-secret-key"},
          ],
        },
      ],
      "/config/": [
        {
          text: "Configuration",
          items: [
            {text: "Overview", link: "/config/"},
            {text: "Environment Variables", link: "/config/environment-variables"},
            {text: "Database", link: "/config/database"},
            {text: "Authentication", link: "/config/authentication"},
          ],
        },
        {text: "Connectors", items: connectors},
      ],
      "/config/connectors/": [
        {text: "Connectors", items: connectors},
      ],
      "/architecture/": [
        {
          text: "Architecture",
          items: [
            {text: "Overview", link: "/architecture/"},
            {text: "Identity Graph", link: "/architecture/identity-graph"},
          ],
        },
      ],
      "/run/": [
        {
          text: "Running & Operations",
          items: [
            {text: "Overview", link: "/run/"},
            {text: "Real-time synchronization", link: "/run/real-time-synchronization"},
            {text: "Starting Components", link: "/run/#starting-the-application"},
            {text: "Viewing Logs", link: "/run/#viewing-logs"},
            {text: "Manual Sync", link: "/run/#manual-sync-operations"},
            {text: "Health Checks", link: "/run/#health-checks"},
            {text: "Backup", link: "/run/#backup-operations"},
            {text: "Updates", link: "/run/#updates-and-upgrades"},
            {text: "Troubleshooting", link: "/run/#troubleshooting"},
          ],
        },
      ],
    },
    search: {
      provider: "local",
    },
    socialLinks: [
      {icon: "github", link: "https://github.com/open-sspm/open-sspm", ariaLabel: "Open-SSPM on GitHub"},
    ],
    footer: {
      message: "Released under the MIT License.",
      copyright: "Copyright Open-SSPM contributors",
    },
  },
});
