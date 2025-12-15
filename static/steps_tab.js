/**
 * Task Instance Steps Tab Plugin
 *
 * Displays a list of sub-tasks/steps within a task instance.
 * Each step has a status and flexible key-value metadata.
 * Supports both light and dark mode using Airflow's color scheme.
 */

(function() {
  var React = window.React;
  var useState = React.useState;
  var useEffect = React.useEffect;
  var useCallback = React.useCallback;

  // API base URL
  var API_BASE = "/plugins/task_steps";

  // Detect dark mode - Airflow 3.x sets "dark" class on html element
  function isDarkMode() {
    // Airflow 3.x uses "dark" class on documentElement
    if (document.documentElement.classList.contains("dark")) return true;

    // Fallback checks for other possible indicators
    var theme = document.documentElement.getAttribute("data-theme") ||
                document.body.getAttribute("data-theme");
    if (theme === "dark") return true;

    // Default to light mode
    return false;
  }

  // Theme colors - aligned with Airflow's Chakra UI theme
  var THEMES = {
    light: {
      // Base colors
      bg: "#ffffff",
      bgSecondary: "#f7fafc",
      bgTertiary: "#edf2f7",
      border: "#e2e8f0",
      borderHover: "#cbd5e0",
      text: "#1a202c",
      textSecondary: "#4a5568",
      textMuted: "#718096",
      textSubtle: "#a0aec0",
      // Airflow brand
      primary: "#017cee",
      primaryHover: "#0166c7",
      // Shadow
      shadow: "0 1px 3px rgba(0,0,0,0.1)",
      // Status colors (light mode)
      status: {
        pending: { bg: "#e2e8f0", text: "#4a5568", border: "#cbd5e0" },
        running: { bg: "#bee3f8", text: "#2b6cb0", border: "#90cdf4" },
        deferred: { bg: "#e9d8fd", text: "#6b46c1", border: "#d6bcfa" },
        done: { bg: "#c6f6d5", text: "#276749", border: "#9ae6b4" },
        warning: { bg: "#fefcbf", text: "#975a16", border: "#f6e05e" },
        failed: { bg: "#fed7d7", text: "#c53030", border: "#fc8181" },
        skipped: { bg: "#e2e8f0", text: "#718096", border: "#a0aec0" }
      },
      error: { bg: "#fed7d7", text: "#c53030" }
    },
    dark: {
      // Base colors - Airflow dark theme
      bg: "#1a202c",
      bgSecondary: "#2d3748",
      bgTertiary: "#4a5568",
      border: "#4a5568",
      borderHover: "#718096",
      text: "#f7fafc",
      textSecondary: "#e2e8f0",
      textMuted: "#a0aec0",
      textSubtle: "#718096",
      // Airflow brand
      primary: "#4299e1",
      primaryHover: "#63b3ed",
      // Shadow
      shadow: "0 1px 3px rgba(0,0,0,0.3)",
      // Status colors (dark mode - adjusted for better contrast)
      status: {
        pending: { bg: "#4a5568", text: "#e2e8f0", border: "#718096" },
        running: { bg: "#2c5282", text: "#bee3f8", border: "#4299e1" },
        deferred: { bg: "#553c9a", text: "#e9d8fd", border: "#805ad5" },
        done: { bg: "#276749", text: "#c6f6d5", border: "#48bb78" },
        warning: { bg: "#975a16", text: "#fefcbf", border: "#d69e2e" },
        failed: { bg: "#9b2c2c", text: "#fed7d7", border: "#e53e3e" },
        skipped: { bg: "#4a5568", text: "#a0aec0", border: "#718096" }
      },
      error: { bg: "#9b2c2c", text: "#fed7d7" }
    }
  };

  // Get current theme
  function getTheme() {
    return isDarkMode() ? THEMES.dark : THEMES.light;
  }

  // Fetch steps grouped by try from the API
  function fetchStepsByTry(dagId, runId, taskId, mapIndex) {
    var params = new URLSearchParams({
      dag_id: dagId,
      run_id: runId,
      task_id: taskId,
      map_index: mapIndex !== undefined && mapIndex !== null ? mapIndex : -1
    });

    return fetch(API_BASE + "/steps/by-try?" + params.toString(), {
      credentials: "same-origin"
    })
      .then(function(response) {
        if (!response.ok) {
          throw new Error("Failed to fetch steps: " + response.status);
        }
        return response.json();
      })
      .then(function(data) {
        // Transform API response
        return {
          tries: data.tries.map(function(tryItem) {
            return {
              tryNumber: tryItem.try_number,
              steps: tryItem.steps.map(function(step) {
                return {
                  id: step.id,
                  name: step.step_name,
                  status: step.step_status,
                  metadata: step.metadata || {},
                  tryNumber: step.try_number
                };
              }),
              stepCount: tryItem.step_count
            };
          }),
          latestTry: data.latest_try,
          totalTries: data.total_tries,
          totalSteps: data.total_steps
        };
      });
  }

  // Status configuration (icons and labels only - colors come from theme)
  var STATUS_CONFIG = {
    pending: { icon: "\u25CB", label: "PENDING" },
    running: { icon: "\u25D0", label: "RUNNING", animate: true },
    deferred: { icon: "\u23F8", label: "DEFERRED" },
    done: { icon: "\u2713", label: "DONE" },
    warning: { icon: "\u26A0", label: "WARNING" },
    failed: { icon: "\u2717", label: "FAILED" },
    skipped: { icon: "\u23ED", label: "SKIPPED" }
  };

  // Generate styles based on current theme
  function getStyles(theme) {
    return {
      container: {
        padding: "24px",
        fontFamily: "system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif",
        maxWidth: "900px",
        color: theme.text
      },
      stepsList: {
        display: "flex",
        flexDirection: "column",
        gap: "8px"
      },
      stepCard: {
        backgroundColor: theme.bg,
        border: "1px solid " + theme.border,
        borderRadius: "8px",
        overflow: "hidden",
        boxShadow: theme.shadow
      },
      stepHeader: {
        display: "flex",
        alignItems: "center",
        padding: "10px 14px",
        cursor: "pointer",
        userSelect: "none",
        transition: "background-color 0.15s"
      },
      stepHeaderHover: {
        backgroundColor: theme.bgSecondary
      },
      statusIcon: {
        width: "24px",
        height: "24px",
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        borderRadius: "50%",
        fontSize: "14px",
        fontWeight: "bold",
        marginRight: "12px",
        flexShrink: 0
      },
      stepInfo: {
        flex: 1,
        minWidth: 0,
        display: "flex",
        alignItems: "center",
        gap: "8px"
      },
      stepName: {
        fontSize: "14px",
        fontWeight: "500",
        color: theme.text
      },
      stepIndex: {
        fontSize: "12px",
        color: theme.textSubtle
      },
      statusBadge: {
        display: "inline-flex",
        alignItems: "center",
        padding: "4px 10px",
        borderRadius: "4px",
        fontSize: "11px",
        fontWeight: "600",
        letterSpacing: "0.5px",
        marginLeft: "12px"
      },
      expandIcon: {
        marginLeft: "12px",
        color: theme.textSubtle,
        fontSize: "18px",
        transition: "transform 0.2s"
      },
      expandIconOpen: {
        transform: "rotate(180deg)"
      },
      metadataSection: {
        borderTop: "1px solid " + theme.border,
        backgroundColor: theme.bgSecondary,
        padding: "12px"
      },
      metadataGrid: {
        display: "grid",
        gridTemplateColumns: "repeat(auto-fill, minmax(200px, 1fr))",
        gap: "12px"
      },
      metadataItem: {
        display: "flex",
        flexDirection: "column"
      },
      metadataKey: {
        fontSize: "11px",
        fontWeight: "600",
        color: theme.textMuted,
        textTransform: "uppercase",
        letterSpacing: "0.5px",
        marginBottom: "4px"
      },
      metadataValue: {
        fontSize: "14px",
        color: theme.textSecondary,
        fontFamily: "'SF Mono', 'Consolas', monospace",
        wordBreak: "break-word"
      },
      emptyState: {
        textAlign: "center",
        padding: "48px",
        color: theme.textMuted
      },
      errorState: {
        textAlign: "center",
        padding: "24px",
        color: theme.error.text,
        backgroundColor: theme.error.bg,
        borderRadius: "8px",
        marginBottom: "16px"
      },
      retryButton: {
        padding: "8px 16px",
        backgroundColor: theme.primary,
        color: "white",
        border: "none",
        borderRadius: "6px",
        cursor: "pointer",
        fontSize: "14px",
        fontWeight: "500",
        marginTop: "8px"
      },
      tryTabs: {
        display: "flex",
        alignItems: "center",
        gap: "8px",
        marginBottom: "16px"
      },
      tryTabsLabel: {
        fontSize: "14px",
        fontWeight: "500",
        color: theme.textSecondary,
        marginRight: "4px"
      },
      tryTab: {
        padding: "4px 12px",
        backgroundColor: theme.bgTertiary,
        border: "none",
        borderRadius: "9999px",
        cursor: "pointer",
        fontSize: "13px",
        fontWeight: "500",
        color: theme.textSecondary,
        transition: "all 0.15s"
      },
      tryTabActive: {
        backgroundColor: theme.primary,
        color: "white"
      },
      stepsHeader: {
        display: "flex",
        justifyContent: "space-between",
        alignItems: "center",
        marginBottom: "12px"
      },
      stepsInfo: {
        fontSize: "13px",
        color: theme.textMuted
      }
    };
  }

  // Format metadata value for display
  function formatValue(value) {
    if (Array.isArray(value)) {
      return value.join(", ");
    }
    if (typeof value === "boolean") {
      return value ? "Yes" : "No";
    }
    if (typeof value === "number") {
      return value.toLocaleString();
    }
    if (typeof value === "object" && value !== null) {
      return JSON.stringify(value);
    }
    return String(value);
  }

  // Step Card Component
  function StepCard(props) {
    var step = props.step;
    var index = props.index;
    var theme = props.theme;
    var styles = props.styles;

    var expandedState = useState(step.status === "running");
    var isExpanded = expandedState[0];
    var setIsExpanded = expandedState[1];

    var hoverState = useState(false);
    var isHovered = hoverState[0];
    var setIsHovered = hoverState[1];

    var config = STATUS_CONFIG[step.status] || STATUS_CONFIG.pending;
    var statusColors = theme.status[step.status] || theme.status.pending;
    var metadataEntries = Object.entries(step.metadata || {});

    var headerStyle = Object.assign({}, styles.stepHeader, isHovered ? styles.stepHeaderHover : {});
    var iconStyle = Object.assign({}, styles.statusIcon, {
      backgroundColor: statusColors.bg,
      color: statusColors.text,
      border: "2px solid " + statusColors.border,
      animation: config.animate ? "pulse 1.5s ease-in-out infinite" : "none"
    });
    var badgeStyle = Object.assign({}, styles.statusBadge, {
      backgroundColor: statusColors.bg,
      color: statusColors.text
    });
    var expandStyle = Object.assign({}, styles.expandIcon, isExpanded ? styles.expandIconOpen : {});

    return React.createElement(
      "div",
      { style: styles.stepCard },
      React.createElement(
        "div",
        {
          style: headerStyle,
          onClick: function() { setIsExpanded(!isExpanded); },
          onMouseEnter: function() { setIsHovered(true); },
          onMouseLeave: function() { setIsHovered(false); }
        },
        React.createElement("div", { style: iconStyle }, config.icon),
        React.createElement(
          "div",
          { style: styles.stepInfo },
          React.createElement("span", { style: styles.stepName }, step.name),
          React.createElement("span", { style: styles.stepIndex }, "Step " + (index + 1))
        ),
        React.createElement("span", { style: badgeStyle }, config.label),
        metadataEntries.length > 0 && React.createElement("span", { style: expandStyle }, "\u25BC")
      ),
      isExpanded && metadataEntries.length > 0 && React.createElement(
        "div",
        { style: styles.metadataSection },
        React.createElement(
          "div",
          { style: styles.metadataGrid },
          metadataEntries.map(function(entry) {
            var key = entry[0];
            var value = entry[1];
            return React.createElement(
              "div",
              { key: key, style: styles.metadataItem },
              React.createElement("span", { style: styles.metadataKey }, key.replace(/_/g, " ")),
              React.createElement("span", { style: styles.metadataValue }, formatValue(value))
            );
          })
        )
      )
    );
  }

  // Try Tabs Component (pill style like Airflow logs tab)
  function TryTabs(props) {
    var tries = props.tries;
    var selectedTry = props.selectedTry;
    var onSelectTry = props.onSelectTry;
    var styles = props.styles;

    // Sort tries by try number ascending for display
    var sortedTries = tries.slice().sort(function(a, b) {
      return a.tryNumber - b.tryNumber;
    });

    return React.createElement(
      "div",
      { style: styles.tryTabs },
      React.createElement("span", { style: styles.tryTabsLabel }, "Try:"),
      sortedTries.map(function(tryItem) {
        var isActive = tryItem.tryNumber === selectedTry;
        var tabStyle = Object.assign(
          {},
          styles.tryTab,
          isActive ? styles.tryTabActive : {}
        );

        return React.createElement(
          "button",
          {
            key: tryItem.tryNumber,
            style: tabStyle,
            onClick: function() { onSelectTry(tryItem.tryNumber); }
          },
          String(tryItem.tryNumber)
        );
      })
    );
  }

  // Main Steps Tab Component
  function TaskStepsTab(props) {
    var dagId = props.dagId;
    var taskId = props.taskId;
    var runId = props.runId;
    var mapIndex = props.mapIndex;

    var dataState = useState(null);
    var data = dataState[0];
    var setData = dataState[1];

    var selectedTryState = useState(null);
    var selectedTry = selectedTryState[0];
    var setSelectedTry = selectedTryState[1];

    var loadingState = useState(true);
    var loading = loadingState[0];
    var setLoading = loadingState[1];

    var errorState = useState(null);
    var error = errorState[0];
    var setError = errorState[1];

    // Theme state - re-render when theme changes
    var themeState = useState(getTheme());
    var theme = themeState[0];
    var setTheme = themeState[1];

    // Generate styles based on current theme
    var styles = getStyles(theme);

    // Load steps function
    var loadSteps = useCallback(function() {
      setError(null);

      fetchStepsByTry(dagId, runId, taskId, mapIndex)
        .then(function(fetchedData) {
          setData(fetchedData);
          // Auto-select latest try if not already selected
          if (selectedTry === null && fetchedData.latestTry > 0) {
            setSelectedTry(fetchedData.latestTry);
          }
          setLoading(false);
        })
        .catch(function(err) {
          console.error("Failed to fetch steps:", err);
          setError(err.message || "Failed to load steps");
          setLoading(false);
        });
    }, [dagId, runId, taskId, mapIndex, selectedTry]);

    // Initial load
    useEffect(function() {
      loadSteps();
    }, [loadSteps]);

    // Auto-refresh every second while tab is open
    useEffect(function() {
      var interval = setInterval(loadSteps, 5000);
      return function() { clearInterval(interval); };
    }, [loadSteps]);

    // Listen for theme changes
    useEffect(function() {
      // Check theme periodically (handles Airflow UI theme toggle)
      var themeCheck = setInterval(function() {
        var newTheme = getTheme();
        if (newTheme !== theme) {
          setTheme(newTheme);
        }
      }, 500);

      // Listen for system preference changes
      var mediaQuery = window.matchMedia("(prefers-color-scheme: dark)");
      var handleChange = function() {
        setTheme(getTheme());
      };
      if (mediaQuery.addEventListener) {
        mediaQuery.addEventListener("change", handleChange);
      }

      // Watch for DOM attribute changes (Chakra UI theme)
      var observer = new MutationObserver(function() {
        setTheme(getTheme());
      });
      observer.observe(document.documentElement, {
        attributes: true,
        attributeFilter: ["data-theme", "class", "style"]
      });
      observer.observe(document.body, {
        attributes: true,
        attributeFilter: ["data-theme", "class"]
      });

      return function() {
        clearInterval(themeCheck);
        if (mediaQuery.removeEventListener) {
          mediaQuery.removeEventListener("change", handleChange);
        }
        observer.disconnect();
      };
    }, [theme]);

    // Inject CSS animation
    useEffect(function() {
      var styleId = "task-steps-plugin-styles";
      if (!document.getElementById(styleId)) {
        var styleEl = document.createElement("style");
        styleEl.id = styleId;
        styleEl.textContent = "@keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.5; } }";
        document.head.appendChild(styleEl);
      }
    }, []);

    if (loading && !data) {
      return React.createElement(
        "div",
        { style: Object.assign({}, styles.container, styles.emptyState) },
        "Loading steps..."
      );
    }

    if (error && !data) {
      return React.createElement(
        "div",
        { style: styles.container },
        React.createElement(
          "div",
          { style: styles.errorState },
          "Error: " + error,
          React.createElement("br", null),
          React.createElement(
            "button",
            { style: styles.retryButton, onClick: loadSteps },
            "Retry"
          )
        )
      );
    }

    if (!data || data.totalSteps === 0) {
      return React.createElement(
        "div",
        { style: Object.assign({}, styles.container, styles.emptyState) },
        React.createElement("p", null, "No steps found for this task instance."),
        React.createElement("p", { style: { fontSize: "14px", marginTop: "8px" } }, "Steps will appear here when the task reports them.")
      );
    }

    // Find the currently selected try's data
    var currentTryData = data.tries.find(function(a) {
      return a.tryNumber === selectedTry;
    });
    var currentSteps = currentTryData ? currentTryData.steps : [];

    return React.createElement(
      "div",
      { style: styles.container },
      error && React.createElement(
        "div",
        { style: styles.errorState },
        "Error refreshing: " + error
      ),
      // Show try tabs if multiple tries exist
      data.totalTries > 1 && React.createElement(TryTabs, {
        tries: data.tries,
        selectedTry: selectedTry,
        onSelectTry: setSelectedTry,
        styles: styles
      }),
      // Show steps info header
      React.createElement(
        "div",
        { style: styles.stepsHeader },
        React.createElement(
          "span",
          { style: styles.stepsInfo },
          data.totalTries > 1
            ? "Showing " + currentSteps.length + " step" + (currentSteps.length !== 1 ? "s" : "") + " from try " + selectedTry + " of " + data.totalTries
            : currentSteps.length + " step" + (currentSteps.length !== 1 ? "s" : "")
        )
      ),
      // Steps list
      React.createElement(
        "div",
        { style: styles.stepsList },
        currentSteps.map(function(step, index) {
          return React.createElement(StepCard, {
            key: step.id,
            step: step,
            index: index,
            theme: theme,
            styles: styles
          });
        })
      )
    );
  }

  // Assign to globals - name must match "name" in plugin.py
  window.Steps = TaskStepsTab;
  window.AirflowPlugin = TaskStepsTab;
  if (typeof globalThis !== 'undefined') {
    globalThis.Steps = TaskStepsTab;
    globalThis.AirflowPlugin = TaskStepsTab;
  }
})();

// ES module export as fallback
var Steps = window.Steps;
export default Steps;
export { Steps };
