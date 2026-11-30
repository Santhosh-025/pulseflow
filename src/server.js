require("dotenv").config({ quiet: true });

const app = require("./app");

const PORT = Number(process.env.PORT) || 3000;

if (require.main === module) {
    app.listen(PORT, () => {
        console.log(`PulseFlow running on port ${PORT}`);
    });
}
