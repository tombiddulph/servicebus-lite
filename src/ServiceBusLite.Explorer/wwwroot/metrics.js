// A disconnected or hidden tab must not keep the server sampling.
customElements.define("metric-refresh", class extends HTMLElement {
    connectedCallback() {
        this.timer = setInterval(() => {
            if (!document.hidden && !document.querySelector("#components-reconnect-modal[open]") &&
                this.querySelector("input")?.checked)
                this.querySelector("button")?.click();
        }, 5100);
    }
    disconnectedCallback() { clearInterval(this.timer); }
});
