/*
 * Part of the nano Zeebe differential-trace harness (formal/traces, #1391).
 */
package io.nanobpm.traces;

import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;

/**
 * Adds BPMN DI to a harvested model whose builder output has none (or only part of it).
 *
 * <p>AGENTS.md: all BPMN models need DI. Zeebe's fluent builder does not lay out every model it
 * builds, so the harvest lays those out here: a layered left-to-right layout per container
 * (process or sub-process), sub-processes drawn expanded around their children, boundary events
 * on their host's bottom edge, a collaboration's pools around their process (black-box pools
 * below) with its message flows. The model itself is kept byte for byte: any existing diagram is
 * dropped and a complete one is inserted before the closing {@code definitions} tag (anything
 * after it, such as a trailing comment, stays after it). It needs
 * only the JDK, so the harness depends on no other tool (#3608 replaced the external layout
 * binary it used before).
 */
final class Layout {

  private static final String BPMN = "http://www.omg.org/spec/BPMN/20100524/MODEL";
  private static final String BPMN_DI = "http://www.omg.org/spec/BPMN/20100524/DI";
  private static final Pattern DIAGRAM_START =
      Pattern.compile("<([\\w.-]+:)?BPMNDiagram(?=[\\s/>])");
  /** CDATA sections, comments and processing instructions: their text is never markup. */
  private static final Pattern OPAQUE =
      Pattern.compile(
          "<!\\[CDATA\\[[\\s\\S]*?(?:]]>|$)|<!--[\\s\\S]*?(?:-->|$)|<\\?[\\s\\S]*?(?:\\?>|$)");
  private static final Pattern DEFINITIONS_END =
      Pattern.compile("</([\\w.-]+:)?definitions\\s*>");

  /** Containers whose flow-node children are laid out inside them. */
  private static final Set<String> CONTAINERS =
      Set.of("subProcess", "adHocSubProcess", "transaction");

  private static final Set<String> EVENTS =
      Set.of(
          "startEvent", "endEvent", "intermediateCatchEvent", "intermediateThrowEvent",
          "boundaryEvent");
  private static final Set<String> GATEWAYS =
      Set.of(
          "exclusiveGateway", "parallelGateway", "inclusiveGateway", "eventBasedGateway",
          "complexGateway");
  private static final Set<String> ACTIVITIES =
      Set.of(
          "task", "serviceTask", "userTask", "sendTask", "receiveTask", "scriptTask",
          "businessRuleTask", "manualTask", "callActivity", "subProcess", "adHocSubProcess",
          "transaction");

  private static final int GAP_X = 50;
  private static final int GAP_Y = 40;
  private static final int PAD = 30;
  /** Width of a pool's label band, left of its process's layout. */
  private static final int POOL_LABEL = 30;

  private Layout() {}

  /**
   * Allocates ids for generated DI elements that are unique in the document: every id the model
   * keeps is reserved, and {@code <base>} gets a numeric suffix when it is already taken (so a
   * model with nodes {@code start} and {@code start_di} never yields two {@code start_di}).
   */
  private static final class Ids {
    private final Set<String> taken = new HashSet<>();

    Ids(final Document doc) {
      reserve(doc.getDocumentElement());
    }

    private void reserve(final Element e) {
      if (e.hasAttribute("id")) {
        taken.add(e.getAttribute("id"));
      }
      for (Node n = e.getFirstChild(); n != null; n = n.getNextSibling()) {
        if (n instanceof Element c) {
          reserve(c);
        }
      }
    }

    String next(final String base) {
      String id = base;
      for (int i = 2; !taken.add(id); i++) {
        id = base + "_" + i;
      }
      return id;
    }
  }

  /** A laid-out node: its bounds, relative to its container until {@link #offset}. */
  private static final class Box {
    final String id;
    final String tag;
    int x;
    int y;
    int w;
    int h;
    final List<Box> children = new ArrayList<>();
    final List<Box> boundaries = new ArrayList<>();

    Box(final String id, final String tag) {
      this.id = id;
      this.tag = tag;
    }

    void offset(final int dx, final int dy) {
      x += dx;
      y += dy;
      for (final Box c : children) {
        c.offset(dx, dy);
      }
      for (final Box b : boundaries) {
        b.offset(dx, dy);
      }
    }
  }

  /**
   * Returns {@code xml} with complete BPMN DI covering every flow node and flow: one diagram per
   * collaboration (its pools around the processes its participants reference, black-box pools
   * below, and its message flows), then one diagram per process no participant references.
   */
  static String addDi(final String xml) throws IOException {
    final Document doc = parse(xml);
    final String stripped = stripDiagrams(xml);
    // Reserve the ids the output keeps (the old diagrams are dropped, so theirs are free).
    final Ids ids = new Ids(parse(stripped));
    final List<Element> processes = children(doc.getDocumentElement(), Set.of("process"));
    if (processes.isEmpty()) {
      throw new IOException("no bpmn:process to lay out");
    }
    final Map<String, Element> byId = new LinkedHashMap<>();
    for (final Element process : processes) {
      byId.put(process.getAttribute("id"), process);
    }
    final Set<String> pooled = new HashSet<>();
    final StringBuilder di = new StringBuilder();
    for (final Element c : children(doc.getDocumentElement(), Set.of("collaboration"))) {
      final StringBuilder shapes = new StringBuilder();
      final StringBuilder edges = new StringBuilder();
      collaboration(c, byId, pooled, shapes, edges, ids);
      diagram(di, ids, c.getAttribute("id"), shapes, edges);
    }
    for (final Element process : processes) {
      if (pooled.contains(process.getAttribute("id"))) {
        continue;
      }
      final Map<String, Box> boxes = new HashMap<>();
      final List<Element> own = new ArrayList<>();
      final Box root = layoutContainer(process, boxes, own);
      root.offset(PAD, PAD);
      final StringBuilder shapes = new StringBuilder();
      final StringBuilder edges = new StringBuilder();
      processDi(root, own, boxes, shapes, edges, ids);
      diagram(di, ids, root.id, shapes, edges);
    }
    final int end = closingDefinitions(stripped);
    if (end < 0) {
      throw new IOException("no closing definitions tag");
    }
    return stripped.substring(0, end) + di + stripped.substring(end);
  }

  /** The shapes and sequence-flow edges of a laid-out process, already at its final offset. */
  private static void processDi(
      final Box root,
      final List<Element> own,
      final Map<String, Box> boxes,
      final StringBuilder shapes,
      final StringBuilder edges,
      final Ids ids)
      throws IOException {
    for (final Box c : root.children) {
      emitShapes(c, shapes, ids);
    }
    for (final Element f : own) {
      final Box s = boxes.get(f.getAttribute("sourceRef"));
      final Box t = boxes.get(f.getAttribute("targetRef"));
      if (s == null || t == null) {
        throw new IOException(
            "sequence flow " + f.getAttribute("id") + " joins an element that is not laid out");
      }
      edges.append(edge(f.getAttribute("id"), s, t, ids));
    }
  }

  /**
   * Emits one collaboration's diagram content: a pool around each referenced process, laid out
   * afresh for this plane (so a process two collaborations share is drawn completely in both, and
   * recorded in {@code pooled} so it gets no standalone diagram), a black-box pool below them for
   * each participant without a process, and an edge per message flow.
   */
  private static void collaboration(
      final Element c,
      final Map<String, Element> processes,
      final Set<String> pooled,
      final StringBuilder shapes,
      final StringBuilder edges,
      final Ids ids)
      throws IOException {
    final Map<String, Box> boxes = new HashMap<>();
    final List<Element> participants = children(c, Set.of("participant"));
    final List<Element> blackBoxes = new ArrayList<>();
    int y = 0;
    for (final Element p : participants) {
      final Element process = processes.get(p.getAttribute("processRef"));
      if (process == null) {
        blackBoxes.add(p);
        continue;
      }
      pooled.add(process.getAttribute("id"));
      final List<Element> own = new ArrayList<>();
      final Box root = layoutContainer(process, boxes, own);
      root.offset(PAD, PAD + y);
      y += root.h + GAP_Y;
      pool(p, root.x - POOL_LABEL, root.y, root.w + POOL_LABEL, root.h, boxes, shapes, ids);
      processDi(root, own, boxes, shapes, edges, ids);
    }
    for (final Element p : blackBoxes) {
      pool(p, PAD - POOL_LABEL, PAD + y, 600, 60, boxes, shapes, ids);
      y += 60 + GAP_Y;
    }
    for (final Element f : children(c, Set.of("messageFlow"))) {
      final Box s = boxes.get(f.getAttribute("sourceRef"));
      final Box t = boxes.get(f.getAttribute("targetRef"));
      if (s == null || t == null) {
        throw new IOException(
            "message flow " + f.getAttribute("id") + " joins an element that is not laid out");
      }
      edges.append(messageEdge(f.getAttribute("id"), s, t, ids));
    }
  }

  private static void pool(
      final Element p,
      final int x,
      final int y,
      final int w,
      final int h,
      final Map<String, Box> boxes,
      final StringBuilder shapes,
      final Ids ids) {
    final Box pool = new Box(p.getAttribute("id"), "participant");
    pool.x = x;
    pool.y = y;
    pool.w = w;
    pool.h = h;
    boxes.put(pool.id, pool);
    shapes
        .append("      <bpmndi:BPMNShape id=\"")
        .append(ids.next(pool.id + "_di"))
        .append("\" bpmnElement=\"")
        .append(pool.id)
        .append("\" isHorizontal=\"true\">\n        ")
        .append(bounds(pool.x, pool.y, pool.w, pool.h))
        .append("\n      </bpmndi:BPMNShape>\n");
  }

  /** A vertical message-flow edge between two shapes in different pools. */
  private static String messageEdge(final String id, final Box s, final Box t, final Ids ids) {
    final boolean down = t.y >= s.y + s.h;
    final int sx = s.x + s.w / 2;
    final int sy = down ? s.y + s.h : s.y;
    final int tx = t.x + t.w / 2;
    final int ty = down ? t.y : t.y + t.h;
    final StringBuilder e =
        new StringBuilder("      <bpmndi:BPMNEdge id=\"")
            .append(ids.next(id + "_di"))
            .append("\" bpmnElement=\"")
            .append(id)
            .append("\">\n");
    final int[][] pts =
        sx == tx
            ? new int[][] {{sx, sy}, {tx, ty}}
            : new int[][] {{sx, sy}, {sx, (sy + ty) / 2}, {tx, (sy + ty) / 2}, {tx, ty}};
    for (final int[] p : pts) {
      e.append(String.format(Locale.ROOT, "        <di:waypoint x=\"%d\" y=\"%d\" />\n", p[0], p[1]));
    }
    return e.append("      </bpmndi:BPMNEdge>\n").toString();
  }

  /**
   * The offset of the closing {@code definitions} tag: the last one in real markup, so trailing
   * comments or processing instructions after the root (and look-alike text inside a comment or
   * CDATA section) are kept where they are. {@code -1} when there is none.
   */
  static int closingDefinitions(final String xml) {
    final List<int[]> opaque = opaqueRanges(xml);
    final Matcher m = DEFINITIONS_END.matcher(xml);
    int last = -1;
    while (m.find()) {
      if (enclosing(opaque, m.start()) == null) {
        last = m.start();
      }
    }
    return last;
  }

  static List<int[]> opaqueRanges(final String xml) {
    final List<int[]> opaque = new ArrayList<>();
    final Matcher o = OPAQUE.matcher(xml);
    while (o.find()) {
      opaque.add(new int[] {o.start(), o.end()});
    }
    return opaque;
  }

  private static void diagram(
      final StringBuilder di,
      final Ids ids,
      final String owner,
      final CharSequence shapes,
      final CharSequence edges) {
    di.append("  <bpmndi:BPMNDiagram xmlns:bpmndi=\"http://www.omg.org/spec/BPMN/20100524/DI\"")
        .append(" xmlns:dc=\"http://www.omg.org/spec/DD/20100524/DC\"")
        .append(" xmlns:di=\"http://www.omg.org/spec/DD/20100524/DI\" id=\"")
        .append(ids.next("nano_harvest_diagram"))
        .append("\">\n")
        .append("    <bpmndi:BPMNPlane id=\"")
        .append(ids.next("nano_harvest_plane"))
        .append("\" bpmnElement=\"")
        .append(owner)
        .append("\">\n")
        .append(shapes)
        .append(edges)
        .append("    </bpmndi:BPMNPlane>\n  </bpmndi:BPMNDiagram>\n");
  }

  /**
   * Removes the existing BPMN diagrams, but only real markup: diagram-looking text inside a CDATA
   * section or a comment (documentation, a script) is model content and is kept verbatim.
   */
  static String stripDiagrams(final String xml) {
    final List<int[]> opaque = opaqueRanges(xml);
    final StringBuilder out = new StringBuilder();
    final Matcher m = DIAGRAM_START.matcher(xml);
    int from = 0;
    int search = 0;
    while (search < xml.length() && m.find(search)) {
      final int[] inside = enclosing(opaque, m.start());
      if (inside != null) {
        search = inside[1];
        continue;
      }
      final int tagEnd = Scenarios.tagEnd(xml, m.end());
      if (tagEnd < 0) {
        break;
      }
      // Only BPMN DI diagrams: an element named BPMNDiagram in another namespace (a vendor
      // extension) is model content and is kept verbatim.
      final String qualifier = m.group(1);
      final String prefix =
          qualifier == null ? "" : qualifier.substring(0, qualifier.length() - 1);
      if (!BPMN_DI.equals(namespaceAt(xml, opaque, m.start(), prefix))) {
        search = tagEnd + 1;
        continue;
      }
      int end =
          xml.charAt(tagEnd - 1) == '/' ? tagEnd + 1 : elementEnd(xml, opaque, tagEnd + 1);
      if (end < 0) {
        break;
      }
      while (end < xml.length() && Character.isWhitespace(xml.charAt(end))) {
        end++;
      }
      out.append(xml, from, m.start());
      from = end;
      search = end;
    }
    return out.append(xml, from, xml.length()).toString();
  }

  /**
   * The namespace {@code prefix} ("" for the default namespace) resolves to in the start tag at
   * {@code pos}: the declarations of that tag and of every enclosing start tag, innermost first.
   * Returns null when the prefix is undeclared.
   */
  private static String namespaceAt(
      final String xml, final List<int[]> opaque, final int pos, final String prefix) {
    final Deque<Map<String, String>> scopes = new ArrayDeque<>();
    int i = 0;
    while (true) {
      final int lt = xml.indexOf('<', i);
      if (lt < 0 || lt > pos) {
        return null;
      }
      final int[] in = enclosing(opaque, lt);
      if (in != null) {
        i = in[1];
        continue;
      }
      final int end = Scenarios.tagEnd(xml, lt + 1);
      if (end < 0) {
        return null;
      }
      i = end + 1;
      final char c = lt + 1 < xml.length() ? xml.charAt(lt + 1) : 0;
      if (c == '!' || c == '?') {
        continue;
      }
      if (c == '/') {
        scopes.poll();
        continue;
      }
      final Map<String, String> decls = namespaceDeclarations(xml, lt + 1, end);
      if (lt == pos) {
        scopes.push(decls);
        for (final Map<String, String> scope : scopes) {
          if (scope.containsKey(prefix)) {
            return scope.get(prefix);
          }
        }
        return null;
      }
      if (xml.charAt(end - 1) != '/') {
        scopes.push(decls);
      }
    }
  }

  /**
   * The end of the element whose start tag closes just before {@code from}: past the closing tag
   * that brings element depth back to zero, counting every nested element (whatever its name or
   * namespace) in real markup only. Returns -1 when the element is unclosed.
   */
  static int elementEnd(final String xml, final List<int[]> opaque, final int from) {
    int depth = 1;
    int i = from;
    while (true) {
      final int lt = xml.indexOf('<', i);
      if (lt < 0) {
        return -1;
      }
      final int[] in = enclosing(opaque, lt);
      if (in != null) {
        i = in[1];
        continue;
      }
      final int end = Scenarios.tagEnd(xml, lt + 1);
      if (end < 0) {
        return -1;
      }
      i = end + 1;
      final char c = lt + 1 < xml.length() ? xml.charAt(lt + 1) : 0;
      if (c == '!' || c == '?') {
        continue;
      }
      if (c == '/') {
        if (--depth == 0) {
          return i;
        }
      } else if (xml.charAt(end - 1) != '/') {
        depth++;
      }
    }
  }

  /**
   * The namespace declarations of the start tag spanning {@code [from, end)} (from just after the
   * {@code <}), read by consuming whole attribute assignments so text inside a quoted value is never
   * mistaken for a declaration. URIs are reference-decoded.
   */
  static Map<String, String> namespaceDeclarations(final String xml, final int from, final int end) {
    final Map<String, String> decls = new HashMap<>();
    int i = from;
    while (i < end && !isNameEnd(xml.charAt(i))) {
      i++;
    }
    while (i < end) {
      while (i < end && Character.isWhitespace(xml.charAt(i))) {
        i++;
      }
      final int nameStart = i;
      while (i < end && !isNameEnd(xml.charAt(i)) && xml.charAt(i) != '=') {
        i++;
      }
      final String name = xml.substring(nameStart, i);
      while (i < end && Character.isWhitespace(xml.charAt(i))) {
        i++;
      }
      if (i >= end || xml.charAt(i) != '=') {
        if (i == nameStart) {
          i++;
        }
        continue;
      }
      i++;
      while (i < end && Character.isWhitespace(xml.charAt(i))) {
        i++;
      }
      if (i >= end || (xml.charAt(i) != '"' && xml.charAt(i) != '\'')) {
        continue;
      }
      final char quote = xml.charAt(i);
      final int close = xml.indexOf(quote, i + 1);
      if (close < 0 || close > end) {
        break;
      }
      final String value = Scenarios.decode(xml.substring(i + 1, close));
      i = close + 1;
      if (name.equals("xmlns")) {
        decls.put("", value);
      } else if (name.startsWith("xmlns:")) {
        decls.put(name.substring(6), value);
      }
    }
    return decls;
  }

  private static boolean isNameEnd(final char c) {
    return Character.isWhitespace(c) || c == '>' || c == '/';
  }

  private static int[] enclosing(final List<int[]> ranges, final int pos) {
    for (final int[] r : ranges) {
      if (pos >= r[0] && pos < r[1]) {
        return r;
      }
    }
    return null;
  }

  private static Document parse(final String xml) throws IOException {
    try {
      final DocumentBuilderFactory f = DocumentBuilderFactory.newInstance();
      f.setNamespaceAware(true);
      f.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
      f.setExpandEntityReferences(false);
      return f.newDocumentBuilder().parse(new InputSource(new StringReader(xml)));
    } catch (ParserConfigurationException | SAXException e) {
      throw new IOException("unparseable BPMN: " + e.getMessage(), e);
    }
  }

  private static List<Element> children(final Element parent, final Set<String> names) {
    final List<Element> out = new ArrayList<>();
    for (Node n = parent.getFirstChild(); n != null; n = n.getNextSibling()) {
      if (n instanceof Element e && BPMN.equals(e.getNamespaceURI())) {
        if (names == null || names.contains(e.getLocalName())) {
          out.add(e);
        }
      }
    }
    return out;
  }

  private static boolean isFlowNode(final String tag) {
    return EVENTS.contains(tag) || GATEWAYS.contains(tag) || ACTIVITIES.contains(tag);
  }

  /**
   * Lays out the direct flow-node children of {@code container} on a rank x row grid: rank by
   * breadth-first distance from the container's sources, row by order within the rank.
   */
  private static Box layoutContainer(
      final Element container, final Map<String, Box> boxes, final List<Element> flows) {
    final Box self = new Box(container.getAttribute("id"), container.getLocalName());
    final Map<String, Box> nodes = new LinkedHashMap<>();
    final List<Element> boundaries = new ArrayList<>();
    final List<Element> local = new ArrayList<>();
    for (final Element e : children(container, null)) {
      final String tag = e.getLocalName();
      if ("sequenceFlow".equals(tag)) {
        local.add(e);
      } else if ("boundaryEvent".equals(tag)) {
        boundaries.add(e);
      } else if (CONTAINERS.contains(tag)) {
        final Box sub = layoutContainer(e, boxes, flows);
        nodes.put(sub.id, sub);
      } else if (isFlowNode(tag)) {
        final Box b = new Box(e.getAttribute("id"), tag);
        size(b);
        nodes.put(b.id, b);
      }
    }
    flows.addAll(local);
    for (final Box b : nodes.values()) {
      boxes.put(b.id, b);
    }

    // Rank: BFS from nodes without an incoming in-container flow; unreached nodes go to rank 0.
    final Map<String, List<String>> out = new HashMap<>();
    final Map<String, Integer> indeg = new HashMap<>();
    for (final Element f : local) {
      final String s = f.getAttribute("sourceRef");
      final String t = f.getAttribute("targetRef");
      if (nodes.containsKey(s) && nodes.containsKey(t)) {
        out.computeIfAbsent(s, k -> new ArrayList<>()).add(t);
        indeg.merge(t, 1, Integer::sum);
      }
    }
    final Map<String, Integer> rank = new LinkedHashMap<>();
    final Deque<String> queue = new ArrayDeque<>();
    for (final String id : nodes.keySet()) {
      if (!indeg.containsKey(id)) {
        rank.put(id, 0);
        queue.add(id);
      }
    }
    while (!queue.isEmpty()) {
      final String id = queue.poll();
      for (final String next : out.getOrDefault(id, List.of())) {
        if (!rank.containsKey(next)) {
          rank.put(next, rank.get(id) + 1);
          queue.add(next);
        }
      }
    }
    for (final String id : nodes.keySet()) {
      rank.putIfAbsent(id, 0);
    }

    // Grid: column width / row height are the largest box in them.
    final Map<Integer, Integer> rowsInRank = new HashMap<>();
    final Map<String, Integer> row = new HashMap<>();
    final Map<Integer, Integer> colW = new HashMap<>();
    final Map<Integer, Integer> rowH = new HashMap<>();
    for (final Box b : nodes.values()) {
      final int r = rank.get(b.id);
      final int w = rowsInRank.merge(r, 1, Integer::sum) - 1;
      row.put(b.id, w);
      colW.merge(r, b.w, Math::max);
      rowH.merge(w, b.h + (hasBoundary(b.id, boundaries) ? 20 : 0), Math::max);
    }
    final Map<Integer, Integer> colX = new HashMap<>();
    int x = 0;
    for (int r = 0; colW.containsKey(r); r++) {
      colX.put(r, x);
      x += colW.getOrDefault(r, 0) + GAP_X;
    }
    final Map<Integer, Integer> rowY = new HashMap<>();
    int y = 0;
    for (int w = 0; rowH.containsKey(w); w++) {
      rowY.put(w, y);
      y += rowH.get(w) + GAP_Y;
    }
    for (final Box b : nodes.values()) {
      final int r = rank.get(b.id);
      final int w = row.get(b.id);
      final int dx = colX.get(r) + (colW.get(r) - b.w) / 2;
      final int dy = rowY.get(w) + (rowH.get(w) - b.h) / 2;
      b.offset(dx - b.x, dy - b.y);
      self.children.add(b);
    }

    // Boundary events sit on their host's bottom edge, left to right.
    final Map<String, Integer> perHost = new HashMap<>();
    for (final Element e : boundaries) {
      final Box b = new Box(e.getAttribute("id"), "boundaryEvent");
      size(b);
      final Box host = nodes.get(e.getAttribute("attachedToRef"));
      final int i = perHost.merge(e.getAttribute("attachedToRef"), 1, Integer::sum) - 1;
      if (host != null) {
        b.x = host.x + 10 + i * (b.w + 8);
        b.y = host.y + host.h - b.h / 2;
        host.boundaries.add(b);
      } else {
        b.x = i * (b.w + 8);
        b.y = y;
        self.children.add(b);
      }
      boxes.put(b.id, b);
    }

    int maxX = 0;
    int maxY = 0;
    for (final Box c : self.children) {
      maxX = Math.max(maxX, c.x + c.w);
      maxY = Math.max(maxY, c.y + c.h);
      for (final Box b : c.boundaries) {
        maxY = Math.max(maxY, b.y + b.h);
      }
    }
    // Children are placed inside the container's padding.
    for (final Box c : self.children) {
      c.offset(PAD, PAD);
    }
    self.w = Math.max(maxX + 2 * PAD, 200);
    self.h = Math.max(maxY + 2 * PAD, 120);
    return self;
  }

  private static boolean hasBoundary(final String host, final List<Element> boundaries) {
    for (final Element e : boundaries) {
      if (host.equals(e.getAttribute("attachedToRef"))) {
        return true;
      }
    }
    return false;
  }

  private static void size(final Box b) {
    if (EVENTS.contains(b.tag)) {
      b.w = 36;
      b.h = 36;
    } else if (GATEWAYS.contains(b.tag)) {
      b.w = 50;
      b.h = 50;
    } else {
      b.w = 100;
      b.h = 80;
    }
  }

  private static void emitShapes(final Box b, final StringBuilder out, final Ids ids) {
    out.append("      <bpmndi:BPMNShape id=\"")
        .append(ids.next(b.id + "_di"))
        .append("\" bpmnElement=\"")
        .append(b.id)
        .append('"');
    if (CONTAINERS.contains(b.tag)) {
      out.append(" isExpanded=\"true\"");
    }
    out.append(">\n        ").append(bounds(b.x, b.y, b.w, b.h)).append("\n      </bpmndi:BPMNShape>\n");
    for (final Box c : b.children) {
      emitShapes(c, out, ids);
    }
    for (final Box c : b.boundaries) {
      emitShapes(c, out, ids);
    }
  }

  private static String bounds(final int x, final int y, final int w, final int h) {
    return String.format(
        Locale.ROOT, "<dc:Bounds x=\"%d\" y=\"%d\" width=\"%d\" height=\"%d\" />", x, y, w, h);
  }

  /** An orthogonal edge: out of the source's right (or bottom) side into the target's left. */
  private static String edge(final String id, final Box s, final Box t, final Ids ids) {
    final boolean boundary = "boundaryEvent".equals(s.tag);
    final int sx = boundary ? s.x + s.w / 2 : s.x + s.w;
    final int sy = boundary ? s.y + s.h : s.y + s.h / 2;
    final int tx = t.x;
    final int ty = t.y + t.h / 2;
    final List<int[]> pts = new ArrayList<>();
    pts.add(new int[] {sx, sy});
    if (boundary) {
      pts.add(new int[] {sx, ty});
    } else if (sy != ty) {
      final int mx = tx > sx ? (sx + tx) / 2 : sx + 20;
      pts.add(new int[] {mx, sy});
      pts.add(new int[] {mx, ty});
    }
    pts.add(new int[] {tx, ty});
    final StringBuilder e =
        new StringBuilder("      <bpmndi:BPMNEdge id=\"")
            .append(ids.next(id + "_di"))
            .append("\" bpmnElement=\"")
            .append(id)
            .append("\">\n");
    for (final int[] p : pts) {
      e.append(String.format(Locale.ROOT, "        <di:waypoint x=\"%d\" y=\"%d\" />\n", p[0], p[1]));
    }
    return e.append("      </bpmndi:BPMNEdge>\n").toString();
  }
}
