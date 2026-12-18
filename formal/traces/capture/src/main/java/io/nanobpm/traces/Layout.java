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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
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
 * on their host's bottom edge. The model itself is kept byte for byte: any existing diagram is
 * dropped and a complete one is inserted before the closing {@code definitions} tag. It needs
 * only the JDK, so the harness depends on no other tool (#3608 replaced the external layout
 * binary it used before).
 */
final class Layout {

  private static final String BPMN = "http://www.omg.org/spec/BPMN/20100524/MODEL";
  private static final Pattern DIAGRAM =
      Pattern.compile(
          "<([\\w.-]+:)?BPMNDiagram\\b(?:[^>]*/>|[\\s\\S]*?</\\1?BPMNDiagram\\s*>)\\s*");
  private static final Pattern DEFINITIONS_END =
      Pattern.compile("</([\\w.-]+:)?definitions\\s*>\\s*$");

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

  /** Returns {@code xml} with a complete BPMN diagram covering every flow node and flow. */
  static String addDi(final String xml) throws IOException {
    final Document doc = parse(xml);
    final StringBuilder di = new StringBuilder();
    final Map<String, Box> boxes = new HashMap<>();
    final List<Element> flows = new ArrayList<>();
    int planeY = 0;
    final List<Element> processes = children(doc.getDocumentElement(), Set.of("process"));
    if (processes.isEmpty()) {
      throw new IOException("no bpmn:process to lay out");
    }
    final StringBuilder shapes = new StringBuilder();
    for (final Element process : processes) {
      final Box root = layoutContainer(process, boxes, flows);
      root.offset(PAD, PAD + planeY);
      planeY += root.h + GAP_Y;
      for (final Box c : root.children) {
        emitShapes(c, shapes);
      }
    }
    final StringBuilder edges = new StringBuilder();
    for (final Element f : flows) {
      final Box s = boxes.get(f.getAttribute("sourceRef"));
      final Box t = boxes.get(f.getAttribute("targetRef"));
      if (s == null || t == null) {
        throw new IOException(
            "sequence flow " + f.getAttribute("id") + " joins an element that is not laid out");
      }
      edges.append(edge(f.getAttribute("id"), s, t));
    }
    final String planeOwner = planeOwner(doc, processes);
    di.append("<bpmndi:BPMNDiagram xmlns:bpmndi=\"http://www.omg.org/spec/BPMN/20100524/DI\"")
        .append(" xmlns:dc=\"http://www.omg.org/spec/DD/20100524/DC\"")
        .append(" xmlns:di=\"http://www.omg.org/spec/DD/20100524/DI\" id=\"nano_harvest_diagram\">\n")
        .append("    <bpmndi:BPMNPlane id=\"nano_harvest_plane\" bpmnElement=\"")
        .append(planeOwner)
        .append("\">\n")
        .append(shapes)
        .append(edges)
        .append("    </bpmndi:BPMNPlane>\n  </bpmndi:BPMNDiagram>\n");
    final String stripped = DIAGRAM.matcher(xml).replaceAll("");
    final var end = DEFINITIONS_END.matcher(stripped);
    if (!end.find()) {
      throw new IOException("no closing definitions tag");
    }
    return stripped.substring(0, end.start()) + "  " + di + stripped.substring(end.start());
  }

  private static String planeOwner(final Document doc, final List<Element> processes) {
    final List<Element> collaborations =
        children(doc.getDocumentElement(), Set.of("collaboration"));
    if (!collaborations.isEmpty()) {
      return collaborations.get(0).getAttribute("id");
    }
    return processes.get(0).getAttribute("id");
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
