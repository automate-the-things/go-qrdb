// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// Entry of the dev-only ui gallery (ui-gallery.html).

import { mount } from "svelte";
import Gallery from "./Gallery.svelte";
import "../app.css";

export default mount(Gallery, { target: document.getElementById("app")! });
