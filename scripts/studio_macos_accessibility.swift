import AppKit
import ApplicationServices

struct Failed: Error { let reason: String }

func get(_ element: AXUIElement, _ key: CFString) -> CFTypeRef? {
    var value: CFTypeRef?
    return AXUIElementCopyAttributeValue(element, key, &value) == .success ? value : nil
}

func children(_ element: AXUIElement) -> [AXUIElement] {
    get(element, kAXChildrenAttribute as CFString) as? [AXUIElement] ?? []
}

func flatten(_ element: AXUIElement, depth: Int = 0) -> [AXUIElement] {
    if depth > 9 { return [element] }
    return [element] + children(element).flatMap { flatten($0, depth: depth + 1) }
}

func retry<T>(_ label: String, _ check: () -> T?) throws -> T {
    for _ in 0..<100 {
        if let result = check() { return result }
        Thread.sleep(forTimeInterval: 0.1)
    }
    throw Failed(reason: "Timed out waiting for \(label).")
}

guard AXIsProcessTrusted() else {
    fputs("The macOS test runner needs Accessibility permission.\n", stderr)
    exit(1)
}
guard CommandLine.arguments.count == 2, let pid = Int32(CommandLine.arguments[1]) else {
    fputs("Pass the process ID of the isolated Studio window.\n", stderr)
    exit(1)
}
let element = AXUIElementCreateApplication(pid)
func elements() -> [AXUIElement] {
    let windows = get(element, kAXWindowsAttribute as CFString) as? [AXUIElement] ?? []
    return windows.flatMap { flatten($0) }
}

func find(_ name: String, attribute: CFString, role: String) throws -> AXUIElement {
    try retry(name) {
        elements().first { (get($0, attribute) as? String) == name
            && (get($0, kAXRoleAttribute as CFString) as? String) == role }
    }
}

func button(_ name: String) throws -> AXUIElement {
    try find(name, attribute: kAXTitleAttribute as CFString, role: "AXButton")
}

func press(_ name: String) throws {
    let target = try button(name)
    let result = AXUIElementPerformAction(target, kAXPressAction as CFString)
    if result != .success { throw Failed(reason: "Could not press \(name) (\(result.rawValue)).") }
}

func prompt(_ name: String, confirm: String) throws {
    let target = try button(name)
    DispatchQueue.global().async {
        AXUIElementPerformAction(target, kAXPressAction as CFString)
    }
    try press(confirm)
}

func setField(_ name: String, _ value: String) throws {
    let control = try find(name, attribute: kAXPlaceholderValueAttribute as CFString, role: "AXTextField")
    let result = AXUIElementSetAttributeValue(control, kAXValueAttribute as CFString, value as CFString)
    if result != .success { throw Failed(reason: "Could not fill \(name) (\(result.rawValue)).") }
}

func texts() -> [String] {
    elements().compactMap { item in
        let role = get(item, kAXRoleAttribute as CFString) as? String
        guard role == "AXStaticText" || role == "AXTextArea" else { return nil }
        return get(item, kAXValueAttribute as CFString) as? String
    }
}

func waitText(_ expected: String) throws {
    _ = try retry(expected) {
        texts().contains { $0.contains(expected) } ? () : nil
    }
}

do {
    guard let fixture = try JSONSerialization.jsonObject(
        with: FileHandle.standardInput.readDataToEndOfFile()
    ) as? [String: String],
        let agentOrigin = fixture["agentOrigin"], let agentKey = fixture["agentKey"],
        let operatorOrigin = fixture["operatorOrigin"], let operatorKey = fixture["operatorKey"],
        let readerId = fixture["readerId"]
    else { throw Failed(reason: "The native Studio fixture is invalid.") }
    try setField("Agent API origin", agentOrigin)
    try setField("Scoped API key or bearer token", agentKey)
    try setField("Local operator origin", operatorOrigin)
    try setField("Local operator key", operatorKey)
    try press("Connect")
    try waitText("Connection verified.")
    try waitText(fixture["backendLabel"] ?? "SQLite")
    try waitText("Agent + local operator")
    print("Native overview verified separate agent and operator access.")

    try press("Documents")
    try press("Load documents")
    try waitText("studio-doc-01")
    try press("Next page")
    try waitText("studio-doc-09")
    try setField("Record ID (optional)", "studio-doc-04")
    try press("Load documents")
    try waitText("studio-doc-04")
    print("Native document first and next pages and record lookup verified.")

    if let id = fixture["memoryId"] {
        try press("Memory")
        try setField("Memory collection", "notes")
        try setField("Scope", "shared")
        try press("List memories")
        try waitText("Corrected Studio decision")
        try setField("Memory ID", id)
        try press("Inspect evidence")
        try waitText("ADR-corrected")
        try press("Temporal history")
        try waitText("ADR-original")
        try waitText("Corrected Studio decision")
        print("Native memory inspector, versioned evidence and temporal history verified.")
    }

    try press("Tool inspector")
    try setField("Tool name", "relaydb_v1_query")
    try press("Show schema")
    try waitText("inputSchema")
    try setField("JSON arguments", "{\"collection\":\"notes\",\"limit\":2}")
    try press("Run tool")
    try waitText("Tool call complete.")
    try setField("Tool name", "relaydb_v1_record_mutate")
    try press("Run tool")
    try waitText("The current token did not discover that tool.")
    print("Native read-only tool discovery, schema, query, and write restriction verified.")

    try press("Agent credentials")
    try press("List keys")
    try waitText("Credentials loaded.")
    try waitText(readerId)
    try prompt("Issue key…", confirm: "Issue key")
    try waitText("Credential issued.")
    let issuedId = try retry("new credential ID") {
        texts().compactMap { text -> String? in
            guard let json = try? JSONSerialization.jsonObject(with: Data(text.utf8))
                as? [String: Any], json["api_key"] == nil else { return nil }
            return json["id"] as? String
        }.first
    }
    _ = try button("Copy one-time key…")
    try setField("Credential ID to revoke", issuedId)
    try prompt("Revoke key…", confirm: "Revoke key")
    try waitText("Credential revoked.")
    print("Native scoped credential inventory, issuance and revocation verified.")

    try press("Backups")
    try press("Refresh backups")
    try waitText("Backups loaded.")
    try prompt("Create backup…", confirm: "Create backup")
    try waitText("Backup requested.")
    print("Studio backup confirmation and creation verified.")

    try press("Disconnect")
    try waitText("Disconnected.")
    print("Native session disconnect verified.")
} catch let failure as Failed {
    fputs("\(failure.reason)\n", stderr)
    exit(1)
} catch {
    fputs("Native Studio fixture was invalid.\n", stderr)
    exit(2)
}
