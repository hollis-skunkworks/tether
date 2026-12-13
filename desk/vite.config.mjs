import { resolve } from "node:path"
import { surfacePage } from "@hollis-labs/surface-page/vite"
import tailwindcss from "@tailwindcss/vite"
import { defineConfig } from "vite"
import declaration from "./web/src/generated/tether-desk.sources.json"

const chat = declaration.modules.find((m) => m.id === "chat")
if (chat?.import !== "github.com/hollis-labs/manifold-modules/modules/chat")
  throw new Error("Expected the shared chat module")
export default defineConfig({
  plugins: [
    tailwindcss(),
    surfacePage({
      theme: "src/components/surface.css",
      moduleSources: {
        [chat.web]: { goModule: declaration.sources[0].module, path: "modules/chat/web/index.tsx" },
      },
    }),
  ],
  resolve: { alias: { "@": resolve(import.meta.dirname, "src") } },
  esbuild: { jsx: "automatic" },
  build: {
    outDir: "cmd/tether-desk/webui/dist",
    emptyOutDir: true,
    rollupOptions: {
      onwarn(warning, warn) {
        if (warning.code !== "MODULE_LEVEL_DIRECTIVE" && warning.code !== "SOURCEMAP_ERROR") warn(warning)
      },
    },
  },
})
