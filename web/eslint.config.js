import js from "@eslint/js";
import globals from "globals";
import reactHooks from "eslint-plugin-react-hooks";
import tseslint from "typescript-eslint";

export default tseslint.config(
  { ignores: ["dist", "node_modules"] },
  {
    extends: [js.configs.recommended, ...tseslint.configs.strict],
    files: ["**/*.{ts,tsx}"],
    languageOptions: { ecmaVersion: 2022, globals: globals.browser },
    plugins: { "react-hooks": reactHooks },
    rules: {
      ...reactHooks.configs.recommended.rules,
      "no-console": ["error", { allow: ["warn", "error"] }],
      // tsconfig enables noUncheckedIndexedAccess, so every indexed read is
      // `T | undefined`. Non-null assertions are only used right after an
      // explicit bounds or membership check, which the type system cannot see.
      "@typescript-eslint/no-non-null-assertion": "off",
    },
  },
);
