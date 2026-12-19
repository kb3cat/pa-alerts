(function () {
  const footer = document.createElement("footer");

  const page = window.location.pathname
    .replace(/\/+$/, "")
    .split("/")
    .pop()
    .replace(/\.html$/i, "")
    .toLowerCase();

  let attribution = "";
  let disclaimer = "";

  const nws = `
    <a href="https://www.weather.gov/"
       target="_blank"
       rel="noopener noreferrer">
      National Weather Service (NWS)
    </a>
  `;

  const windy = `
    <a href="https://www.windy.com/"
       target="_blank"
       rel="noopener noreferrer">
      Windy.com
    </a>
  `;

  const penndot = `
    <a href="https://www.511pa.com/"
       target="_blank"
       rel="noopener noreferrer">
      PennDOT's 511PA service
    </a>
  `;

  const noaa = `
    <a href="https://www.ncei.noaa.gov/"
       target="_blank"
       rel="noopener noreferrer">
      NOAA/NCEI
    </a>
  `;

  const faa = `
    <a href="https://nasstatus.faa.gov/"
       target="_blank"
       rel="noopener noreferrer">
      FAA National Airspace System Status
    </a>
  `;

  const faaOps = `
    <a href="https://www.fly.faa.gov/adv/adv_spt"
       target="_blank"
       rel="noopener noreferrer">
      FAA Operations Plan
    </a>
  `;

  const awc = `
    <a href="https://aviationweather.gov/"
       target="_blank"
       rel="noopener noreferrer">
      NOAA/NWS Aviation Weather Center
    </a>
  `;

  switch (page) {

    case "traffic":
    case "betatraffic":
      attribution = `
        Traffic and roadway restriction data sourced
        from ${penndot}.
      `;

      disclaimer = `
        This independently maintained dashboard is not
        affiliated with or endorsed by PennDOT.
        Information may be delayed or incomplete.
        Refer to 511PA for official roadway information.
      `;
      break;

    case "alerts":
    case "advisories":
    case "hazards":
      attribution = `
        Weather alerts and advisory information sourced
        from the ${nws}.
        Embedded weather visualization provided by ${windy}.
      `;

      disclaimer = `
        This independently maintained dashboard is not
        affiliated with or endorsed by the National Weather
        Service or Windy.com. Information may be delayed
        or incomplete. Refer to the National Weather
        Service for official weather warnings and advisories.
      `;
      break;

    case "rwsctp":
      attribution = `
        Regional weather summary provided by the ${nws}
        in State College, Pennsylvania.
      `;

      disclaimer = `
        This independently maintained dashboard is not
        affiliated with or endorsed by the National Weather
        Service. Refer to the National Weather Service
        for official weather information.
      `;
      break;

    case "stormreports":
      attribution = `
        Local storm report information sourced
        from the ${nws}.
      `;

      disclaimer = `
        Storm reports may be preliminary, incomplete,
        or subject to revision. This independently
        maintained dashboard is not affiliated with
        or endorsed by the National Weather Service.
      `;
      break;

    case "stormsearch":
      attribution = `
        Historical storm event data sourced from ${noaa}.
        Recent preliminary storm reports sourced
        from the ${nws}.
      `;

      disclaimer = `
        Storm event records may be incomplete or subject
        to revision. This independently maintained
        dashboard is not affiliated with or endorsed
        by NOAA or the National Weather Service.
      `;
      break;

    case "airports":
      attribution = `
        Airport status and traffic management information
        sourced from ${faa} and the ${faaOps}.
        Aviation weather observations (METARs)
        sourced from the ${awc}.
      `;

      disclaimer = `
        This independently maintained dashboard is not
        affiliated with or endorsed by the FAA, NOAA,
        or the National Weather Service. Information
        may be delayed, incomplete, or independently
        interpreted. Provided for general situational
        awareness only. Not intended for navigation,
        operational decision-making, or flight planning.
        Refer to official aviation information sources.
      `;
      break;
  }

  footer.innerHTML = `
    <div class="site-footer-inner">

      ${attribution ? `
        <div class="site-footer-attribution">
          ${attribution}
        </div>
      ` : ""}

      ${disclaimer ? `
        <div class="site-footer-disclaimer">
          ${disclaimer}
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
