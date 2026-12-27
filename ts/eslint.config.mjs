import globals from "globals";
import { sssEslintConfig } from "@sss/sss-guis-eslint";

export default sssEslintConfig([
    {
        ignores: [
            "build/**",
            "eslint.config.mjs",
            "node_modules/**",
        ],
    },
    {
        files: [
            "src/**/*.ts",
        ],
        languageOptions: {
            globals: {
                ...globals.browser,
            },
        },
    },
    {
        files: [
            "tests/**/*.ts",
        ],
        languageOptions: {
            globals: {
                ...globals.node,
            },
        },
    },
]);
