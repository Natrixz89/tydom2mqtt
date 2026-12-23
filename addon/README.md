# tydom2mqtt (all fixes)

tydom2mqtt with the open upstream pull requests merged, including local login on the December 2026 Tydom firmware.

1. In Home Assistant, add `https://github.com/Natrixz89/tydom2mqtt` to the repositories of the app (add-on) store.
2. Install **tydom2mqtt (all fixes)**. Home Assistant builds it, which takes a few minutes.
3. Copy the configuration of the official add-on.
4. Stop the official add-on and turn off its **Start on boot** and **Watchdog**, then start this one.

Do not run both at the same time. To go back, stop this one and start the official add-on.
