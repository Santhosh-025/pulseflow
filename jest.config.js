/** @type {import('jest').Config} */
module.exports = {
    testEnvironment: "node",
    testMatch: ["**/src/tests/**/*.test.js"],
    watchman: false,
    // Windows Desktop/OneDrive reparse points report files as symlinks in Node.js;
    // enabling symlinks here (with watchman disabled) allows jest-haste-map to discover test files.
    haste: {
        enableSymlinks: true
    }
};
