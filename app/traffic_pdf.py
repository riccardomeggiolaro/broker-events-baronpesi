"""Report PDF del traffico (dati da traffic_history.py)."""
import io
from datetime import datetime
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.graphics.shapes import Drawing, Line, Rect, String
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.platypus import CondPageBreak, Image, KeepTogether, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from . import traffic_history

LOGO = Path(__file__).parent / "static" / "logo.png"
INK, MUTED, GRID = colors.HexColor("#191919"), colors.HexColor("#666666"), colors.HexColor("#e2e6ec")
UP, DOWN, GAP = colors.HexColor("#257de0"), colors.HexColor("#f47230"), colors.HexColor("#efefef")
WIDTH = A4[0] - 36 * mm - 12  # 12: margine interno del riquadro di ReportLab

BODY = ParagraphStyle("body", fontName="Helvetica", fontSize=9, leading=12.5, textColor=INK)
NOTE = ParagraphStyle("note", parent=BODY, fontSize=8, leading=11, textColor=MUTED)
TITLE = ParagraphStyle("title", parent=BODY, fontName="Helvetica-Bold", fontSize=17, leading=21)
H2 = ParagraphStyle("h2", parent=BODY, fontName="Helvetica-Bold", fontSize=11, leading=14, spaceBefore=12, spaceAfter=5)
WARN = ParagraphStyle("warn", parent=BODY, backColor=colors.HexColor("#fdf4e3"), borderPadding=6, spaceBefore=10, spaceAfter=6)


def _table(rows: list[list], widths: list[float], total: bool = False) -> Table:
    t = Table(rows, colWidths=[w * WIDTH for w in widths], repeatRows=1, hAlign="LEFT")
    style = [
        ("FONT", (0, 0), (-1, -1), "Helvetica", 8.5),
        ("FONT", (0, 0), (-1, 0), "Helvetica-Bold", 8),
        ("TEXTCOLOR", (0, 0), (-1, 0), MUTED),
        ("ALIGN", (1, 0), (-1, -1), "RIGHT"),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("LINEBELOW", (0, 0), (-1, -1), 0.5, GRID),
        ("LEFTPADDING", (0, 0), (0, -1), 0),
        ("RIGHTPADDING", (-1, 0), (-1, -1), 0),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ]
    if total:
        style.append(("FONT", (0, -1), (-1, -1), "Helvetica-Bold", 8.5))
    t.setStyle(TableStyle(style))
    return t


def _nice_max(v: float) -> float:
    """Fondo scala tondo (1, 2 o 5 per una potenza di 10), almeno 1 kbit/s."""
    step = 1000.0
    while True:
        for m in (1, 2, 5):
            if v <= step * m:
                return step * m
        step *= 10


def _chart(rep: traffic_history.Report, index: int, color, top: float, hhmm) -> Drawing:
    left, bottom, height = 58, 16, 84
    d = Drawing(WIDTH, bottom + height + 8)
    width = WIDTH - left
    for f in (0, 0.5, 1):
        y = bottom + height * f
        d.add(Line(left, y, WIDTH, y, strokeColor=GRID, strokeWidth=0.5))
        label = "0" if not f else traffic_history.fmt_rate(top * f).replace(",00 ", " ").replace(",0 ", " ")
        d.add(String(left - 6, y - 2.5, label, fontName="Helvetica", fontSize=7, fillColor=MUTED, textAnchor="end"))
    slot = width / rep.period
    for i, m in enumerate(rep.minutes):
        x = left + i * slot
        if m is None:
            d.add(Rect(x, bottom, slot, height, fillColor=GAP, strokeColor=None))
        elif m[index]:
            h = max(0.5, m[index] * 8 / 60 / top * height)
            w = min(slot - 1.5, 14)
            d.add(Rect(x + (slot - w) / 2, bottom, w, h, fillColor=color, strokeColor=None))
    every = rep.period // 3
    for i in range(0, rep.period + 1, every):
        anchor = "start" if i == 0 else "end" if i == rep.period else "middle"
        d.add(String(left + i * slot, 4, hhmm(rep.start + i), fontName="Helvetica", fontSize=7,
                     fillColor=MUTED, textAnchor=anchor))
    return d


def build(rep: traffic_history.Report, title: str, subtitle: str, names: dict[str, str] | None, tz, size) -> bytes:
    """`names`: nomi degli in-out per il report complessivo, None per quello di un solo in-out.
    `size`: formatta i byte come nel pannello."""
    rate = traffic_history.fmt_rate
    nbytes = lambda n: size(n).replace(".", ",")
    at = lambda minute: datetime.fromtimestamp(minute * 60, tz)
    hhmm = lambda minute: at(minute).strftime("%H:%M")
    end = rep.start + rep.period

    head = Table([[
        [Paragraph(escape(title), TITLE), Paragraph(escape(subtitle), NOTE)],
        Image(str(LOGO), width=38 * mm, height=38 * mm * 266 / 640),
    ]], colWidths=[WIDTH - 42 * mm, 42 * mm])
    head.setStyle(TableStyle([("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 0),
                              ("ALIGN", (1, 0), (1, 0), "RIGHT"), ("VALIGN", (0, 0), (-1, -1), "TOP")]))
    label = "Ultima ora" if rep.period == 60 else f"Ultimi {rep.period} minuti"
    story = [head, Spacer(1, 4), Paragraph(
        f"<b>{label}</b>: dalle {hhmm(rep.start)} alle {hhmm(end)} del {at(end).strftime('%d/%m/%Y')}", BODY)]
    if rep.measured < rep.period:
        story.append(Paragraph(
            f"<b>Dati parziali</b>: la misura era attiva per {rep.measured} minuti su {rep.period}. "
            "Le medie valgono solo sui minuti misurati; quelli mancanti sono in grigio nei grafici.", WARN))

    who = "dall'in-out" if names is None else "dagli in-out"
    story += [
        Paragraph("Riepilogo", H2),
        _table([
            ["", "Dati", "Media", "Minuto più carico"],
            [f"Inviati {who}", nbytes(rep.up), rate(rep.avg(rep.up)), rate(rep.peak_up)],
            [f"Ricevuti {who}", nbytes(rep.down), rate(rep.avg(rep.down)), rate(rep.peak_down)],
        ], [.34, .22, .22, .22]),
    ]
    top = _nice_max(max(rep.peak_up, rep.peak_down))
    for i, (text, color) in enumerate(((f"Inviati {who}, minuto per minuto", UP),
                                       (f"Ricevuti {who}, minuto per minuto", DOWN))):
        story.append(KeepTogether([Paragraph(text, H2), _chart(rep, i, color, top, hhmm)]))

    def split(rows):
        return [[name, nbytes(u), nbytes(d), rate(rep.avg(u)), rate(rep.avg(d))] for name, (u, d) in rows]

    header = ["Inviati", "Ricevuti", "Media invio", "Media ricezione"]
    widths = [.36, .15, .15, .17, .17]
    total = split([("Totale", (rep.up, rep.down))])
    story.append(KeepTogether([
        Paragraph("Per tipo di traffico", H2),
        _table([["Tipo", *header], *split((traffic_history.KINDS.get(k, k), v) for k, v in rep.kinds.items()), *total],
               widths, total=True),
    ]))
    if names is not None:
        both = {**{k: (0, 0) for k in names}, **rep.devices}
        ranked = sorted(both.items(), key=lambda kv: (-sum(kv[1]), kv[0]))
        cell = lambda k: Paragraph(escape(names.get(k) or k) + (
            f"<br/><font size=7 color='#666666'>{escape(k)}</font>" if names.get(k) else ""), BODY)
        story += [CondPageBreak(110), Paragraph("Per in-out, dal più carico", H2),
                  _table([["In-out", *header], *split((cell(k), v) for k, v in ranked), *total], widths, total=True)]

    details, i = [], 0
    while i < rep.period:
        m, first = rep.minutes[i], i
        i += 1
        if m is not None:
            details.append([hhmm(rep.start + first), nbytes(m[0]), nbytes(m[1]), rate(m[0] * 8 / 60), rate(m[1] * 8 / 60)])
            continue
        while i < rep.period and rep.minutes[i] is None:  # i minuti non misurati di seguito stanno in una riga
            i += 1
        span = f" – {hhmm(rep.start + i - 1)}" if i - first > 1 else ""
        details.append([f"{hhmm(rep.start + first)}{span}", "non misurato", "", "", ""])

    story += [
        CondPageBreak(110),
        Paragraph("Come leggere i dati", H2),
        Paragraph(
            "Confronta la media e il minuto più carico con la velocità della linea dell'impianto: gli inviati con "
            "l'upload, i ricevuti con il download. Se si avvicinano, il traffico del broker sta occupando la linea; "
            "se restano molto sotto, un rallentamento ha probabilmente un'altra causa.", BODY),
        Spacer(1, 4),
        Paragraph(
            "Il report conta solo i messaggi scambiati con questo broker, non il resto della rete dell'impianto. "
            "Sono escluse le intestazioni TLS e TCP/IP, quindi il traffico reale sulla linea è un po' più alto. "
            "Un messaggio grande (una pesata con foto) è contato tutto nel minuto in cui finisce di arrivare. "
            "I valori sono medie di un minuto: picchi più brevi non si vedono.", NOTE),
        CondPageBreak(110),
        Paragraph("Dettaglio per minuto", H2),
        _table([["Minuto", *header], *details], widths),
    ]

    created = datetime.now(tz).strftime("%d/%m/%Y %H:%M")

    def footer(canvas, doc):
        canvas.saveState()
        canvas.setFont("Helvetica", 7.5)
        canvas.setFillColor(MUTED)
        canvas.drawString(18 * mm + 6, 10 * mm, f"Creato il {created}")
        canvas.drawRightString(A4[0] - 18 * mm - 6, 10 * mm, f"Pagina {doc.page}")
        canvas.restoreState()

    out = io.BytesIO()
    SimpleDocTemplate(out, pagesize=A4, leftMargin=18 * mm, rightMargin=18 * mm, topMargin=15 * mm,
                      bottomMargin=18 * mm, title=title, author="Baron Pesi Broker MQTT",
                      ).build(story, onFirstPage=footer, onLaterPages=footer)
    return out.getvalue()
