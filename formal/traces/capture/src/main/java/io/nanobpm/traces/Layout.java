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
  private static final Pattern DIAGRAM =
      Pattern.compile(
          "<([\\w.-]+:)?BPMNDiagram\\b(?:[^>]*/>|[\\s\\S]*?</\\1?BPMNDiagram\\s*>)\\s*");
  /** CDATA sections, comments and processing instructions: their text is never markup. */
  private static final Pattern OPAQUE =
      Pattern.compile("(?s)<!\\[CDATA\\[.*?]]>|<!--.*?-->|<\\?.*?\\?>");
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
    int diagrams = 0;
    for (final Element c : children(doc.getDocumentElement(), Set.of("collaboration"))) {
      final StringBuilder shapes = new StringBuilder();
      final StringBuilder edges = new StringBuilder();
      collaboration(c, byId, pooled, shapes, edges);
      diagram(di, suffix(diagrams++), c.getAttribute("id"), shapes, edges);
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
      processDi(root, own, boxes, shapes, edges);
      diagram(di, suffix(diagrams++), root.id, shapes, edges);
    }
    final String stripped = stripDiagrams(xml);
    final int end = closingDefinitions(stripped);
    if (end < 0) {
      throw new IOException("no closing definitions tag");
    }
    return stripped.substring(0, end)
        + uniqueIds(di, modelIds(stripped))
        + stripped.substring(end);
  }

  private static final Pattern ID_ATTR = Pattern.compile("(\\sid=\")([^\"]*)(\")");

  /** Every {@code id} attribute value in the model that keeps its place (diagrams stripped). */
  private static Set<String> modelIds(final String stripped) throws IOException {
    final Set<String> ids = new HashSet<>();
    final org.w3c.dom.NodeList all = parse(stripped).getElementsByTagName("*");
    for (int i = 0; i < all.getLength(); i++) {
      final String id = ((Element) all.item(i)).getAttribute("id");
      if (!id.isEmpty()) {
        ids.add(id);
      }
    }
    return ids;
  }

  /**
   * Gives every generated DI element (diagram, plane, shape, edge) a document-unique id: an id
   * already taken by the model or by an earlier generated element gets the first free
   * {@code _N} suffix (N from 2), so an element drawn in several planes, or a model id that happens
   * to look like a generated one, never yields duplicate XML ids.
   */
  static String uniqueIds(final CharSequence di, final Set<String> reserved) {
    final Set<String> used = new HashSet<>(reserved);
    final Matcher m = ID_ATTR.matcher(di);
    final StringBuilder out = new StringBuilder();
    while (m.find()) {
      String id = m.group(2);
      for (int n = 2; !used.add(id); n++) {
        id = m.group(2) + "_" + n;
      }
      m.appendReplacement(out, Matcher.quoteReplacement(m.group(1) + id + m.group(3)));
    }
    m.appendTail(out);
    return out.toString();
  }

  private static String suffix(final int n) {
    return n == 0 ? "" : "_" + (n + 1);
  }

  /** The shapes and sequence-flow edges of a laid-out process, already at its final offset. */
  private static void processDi(
      final Box root,
      final List<Element> own,
      final Map<String, Box> boxes,
      final StringBuilder shapes,
      final StringBuilder edges)
      throws IOException {
    for (final Box c : root.children) {
      emitShapes(c, shapes);
    }
    for (final Element f : own) {
      final Box s = boxes.get(f.getAttribute("sourceRef"));
      final Box t = boxes.get(f.getAttribute("targetRef"));
      if (s == null || t == null) {
        throw new IOException(
            "sequence flow " + f.getAttribute("id") + " joins an element that is not laid out");
      }
      edges.append(edge(f.getAttribute("id"), s, t));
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
      final StringBuilder edges)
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
      pool(p, root.x - POOL_LABEL, root.y, root.w + POOL_LABEL, root.h, boxes, shapes);
      processDi(root, own, boxes, shapes, edges);
    }
    for (final Element p : blackBoxes) {
      pool(p, PAD - POOL_LABEL, PAD + y, 600, 60, boxes, shapes);
      y += 60 + GAP_Y;
    }
    for (final Element f : children(c, Set.of("messageFlow"))) {
      final Box s = boxes.get(f.getAttribute("sourceRef"));
      final Box t = boxes.get(f.getAttribute("targetRef"));
      if (s == null || t == null) {
        throw new IOException(
            "message flow " + f.getAttribute("id") + " joins an element that is not laid out");
      }
      edges.append(messageEdge(f.getAttribute("id"), s, t));
    }
  }

  private static void pool(
      final Element p,
      final int x,
      final int y,
      final int w,
      final int h,
      final Map<String, Box> boxes,
      final StringBuilder shapes) {
    final Box pool = new Box(p.getAttribute("id"), "participant");
    pool.x = x;
    pool.y = y;
    pool.w = w;
    pool.h = h;
    boxes.put(pool.id, pool);
    shapes
        .append("      <bpmndi:BPMNShape id=\"")
        .append(pool.id)
        .append("_di\" bpmnElement=\"")
        .append(pool.id)
        .append("\" isHorizontal=\"true\">\n        ")
        .append(bounds(pool.x, pool.y, pool.w, pool.h))
        .append("\n      </bpmndi:BPMNShape>\n");
  }

  /** A vertical message-flow edge between two shapes in different pools. */
  private static String messageEdge(final String id, final Box s, final Box t) {
    final boolean down = t.y >= s.y + s.h;
    final int sx = s.x + s.w / 2;
    final int sy = down ? s.y + s.h : s.y;
    final int tx = t.x + t.w / 2;
    final int ty = down ? t.y : t.y + t.h;
    final StringBuilder e =
        new StringBuilder("      <bpmndi:BPMNEdge id=\"")
            .append(id)
            .append("_di\" bpmnElement=\"")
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

  private static List<int[]> opaqueRanges(final String xml) {
    final List<int[]> opaque = new ArrayList<>();
    final Matcher o = OPAQUE.matcher(xml);
    while (o.find()) {
      opaque.add(new int[] {o.start(), o.end()});
    }
    return opaque;
  }

  private static void diagram(
      final StringBuilder di,
      final String suffix,
      final String owner,
      final CharSequence shapes,
      final CharSequence edges) {
    di.append("  <bpmndi:BPMNDiagram xmlns:bpmndi=\"http://www.omg.org/spec/BPMN/20100524/DI\"")
        .append(" xmlns:dc=\"http://www.omg.org/spec/DD/20100524/DC\"")
        .append(" xmlns:di=\"http://www.omg.org/spec/DD/20100524/DI\" id=\"nano_harvest_diagram")
        .append(suffix)
        .append("\">\n")
        .append("    <bpmndi:BPMNPlane id=\"nano_harvest_plane")
        .append(suffix)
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
    final Matcher m = DIAGRAM.matcher(xml);
    int from = 0;
    int search = 0;
    while (search < xml.length() && m.find(search)) {
      final int[] inside = enclosing(opaque, m.start());
      if (inside != null) {
        search = inside[1];
        continue;
      }
      out.append(xml, from, m.start());
      from = m.end();
      search = m.end();
    }
    return out.append(xml, from, xml.length()).toString();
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

  private static void emitShapes(final Box b, final StringBuilder out) {
    out.append("      <bpmndi:BPMNShape id=\"")
        .append(b.id)
        .append("_di\" bpmnElement=\"")
        .append(b.id)
        .append('"');
    if (CONTAINERS.contains(b.tag)) {
      out.append(" isExpanded=\"true\"");
    }
    out.append(">\n        ").append(bounds(b.x, b.y, b.w, b.h)).append("\n      </bpmndi:BPMNShape>\n");
    for (final Box c : b.children) {
      emitShapes(c, out);
    }
    for (final Box c : b.boundaries) {
      emitShapes(c, out);
    }
  }

  private static String bounds(final int x, final int y, final int w, final int h) {
    return String.format(
        Locale.ROOT, "<dc:Bounds x=\"%d\" y=\"%d\" width=\"%d\" height=\"%d\" />", x, y, w, h);
  }

  /** An orthogonal edge: out of the source's right (or bottom) side into the target's left. */
  private static String edge(final String id, final Box s, final Box t) {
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
            .append(id)
            .append("_di\" bpmnElement=\"")
            .append(id)
            .append("\">\n");
    for (final int[] p : pts) {
      e.append(String.format(Locale.ROOT, "        <di:waypoint x=\"%d\" y=\"%d\" />\n", p[0], p[1]));
    }
    return e.append("      </bpmndi:BPMNEdge>\n").toString();
  }
}
