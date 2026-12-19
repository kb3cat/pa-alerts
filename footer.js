(function () {
  const footer = document.createElement("footer");

  const isTrafficPage =
    /\/traffic(?:\.html)?\/?$/i.test(window.location.pathname);

  footer.innerHTML = `
    <div class="site-footer-inner">

      ${isTrafficPage ? `
        <div class="site-footer-attribution">
          Traffic and roadway restriction data sourced from
          <a href="https://www.511pa.com/"
             target="_blank"
             rel="noopener noreferrer">
            PennDOT's 511PA service
          </a>.
        </div>

        <div class="site-footer-disclaimer">
          This independently maintained dashboard is not
          affiliated with or endorsed by PennDOT.
          Information may be delayed or incomplete.
          Refer to 511PA for official roadway information.
        </div>
      ` : ""}

      <a href="https://kb3cat.com/contact.html">
        Contact / Suggestions
      </a>

    </div>
  `;

  footer.className = "site-footer";

  const style = document.createElement("style");

  style.textContent = `
    .site-footer {
      width: 100%;
      margin-top: 32px;
      padding: 14px 0;
      border-top: 1px solid rgba(255,255,255,0.08);
      text-align: center;
      font-size: 12px;
      color: #888;
    }

    .site-footer a {
      color: #888;
      text-decoration: none;
    }

    .site-footer a:hover {
      color: #fff;
      text-decoration: underline;
    }

    .site-footer-attribution,
    .site-footer-disclaimer {
      padding: 0 16px;
      line-height: 1.5;
    }

    .site-footer-attribution {
      margin-bottom: 6px;
      color: #aaa;
    }

    .site-footer-attribution a {
      color: #bfe7ff;
      text-decoration: underline;
    }

    .site-footer-disclaimer {
      max-width: 850px;
      margin: 0 auto 12px;
      font-size: 11px;
      color: #888;
    }
  `;

  document.head.appendChild(style);
  document.body.appendChild(footer);
})();
