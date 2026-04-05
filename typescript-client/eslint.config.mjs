import tseslint from "typescript-eslint";

export default tseslint.config(
  // Ignore generated code, build output, and test infrastructure
  {
    ignores: ["dist/", "node_modules/", "src/generated/"],
  },

  // TypeScript-aware recommended rules for source and tests
  ...tseslint.configs.recommended,

  {
    rules: {
      // Prefer `import type` for type-only imports (enforced by tsc anyway)
      "@typescript-eslint/consistent-type-imports": [
        "error",
        { prefer: "type-imports", fixStyle: "separate-type-imports" },
      ],
      // Allow underscore-prefixed names as intentionally unused
      "@typescript-eslint/no-unused-vars": [
        "error",
        { argsIgnorePattern: "^_", varsIgnorePattern: "^_" },
      ],
    },
  },
);
