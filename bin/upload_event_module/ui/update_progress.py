"""Shared presentation for applying a patch and restoring the desktop window."""
from pathlib import Path

from PyQt6.QtCore import Qt, QVariantAnimation, QEasingCurve
from PyQt6.QtGui import QPixmap
from PyQt6.QtWidgets import QFrame, QLabel, QHBoxLayout, QVBoxLayout


class UpdateProgressCard(QFrame):
    def __init__(self, parent, title):
        super().__init__(parent)
        self.setObjectName("UpdateProgressCard")
        self.setFixedWidth(284)
        row = QHBoxLayout(self)
        row.setContentsMargins(22, 21, 22, 21)
        row.setSpacing(16)
        mark = QLabel(self)
        mark.setFixedSize(44, 44)
        mark.setAlignment(Qt.AlignmentFlag.AlignCenter)
        mark.setStyleSheet("background:#0b4dbb;color:white;border:0;border-radius:10px;font-size:20px;font-weight:600")
        frontend = Path(__file__).resolve().parents[2] / "lan_bitable_template_portal" / "frontend"
        for folder in ("dist", "public"):
            pixmap = QPixmap(str(frontend / folder / "assets" / "clipflow-favicon.svg"))
            if not pixmap.isNull():
                mark.setPixmap(pixmap.scaled(44, 44, Qt.AspectRatioMode.KeepAspectRatio,
                                             Qt.TransformationMode.SmoothTransformation))
                break
        else:
            mark.setText("灯")
        row.addWidget(mark)
        info = QVBoxLayout()
        info.setSpacing(10)
        row.addLayout(info, 1)
        self.label = QLabel(title, self)
        self.label.setWordWrap(True)
        info.addWidget(self.label)
        self.track = QFrame(self)
        self.track.setFixedHeight(4)
        info.addWidget(self.track)
        self.segment = QFrame(self.track)
        self.segment.setStyleSheet("border:0;border-radius:2px;background:qlineargradient(x1:0,y1:0,x2:1,y2:0,stop:0 #2563eb,stop:1 #25bfce)")
        self.motion = QVariantAnimation(self)
        self.motion.setDuration(2200)
        self.motion.setKeyValueAt(0, 0.0)
        self.motion.setKeyValueAt(0.5, 1.0)
        self.motion.setKeyValueAt(1, 0.0)
        self.motion.setEasingCurve(QEasingCurve.Type.InOutSine)
        self.motion.setLoopCount(-1)
        self.motion.valueChanged.connect(self._paint_segment)

    def _paint_segment(self, fraction):
        width = self.track.width()
        size = round(width * 0.4)
        self.segment.setGeometry(round((width - size) * fraction), 0, size, 4)

    def showEvent(self, event):
        super().showEvent(event)
        self._paint_segment(0)
        self.motion.start()

    def hideEvent(self, event):
        self.motion.stop()
        super().hideEvent(event)

    def set_dark(self, dark):
        face, line, ink, track = (
            ("#1a283e", "#344763", "#f1f6ff", "#344763") if dark
            else ("#ffffff", "#dce5f1", "#14243c", "#e1eafa")
        )
        self.setStyleSheet(f"QFrame#UpdateProgressCard {{ background:{face};border:1px solid {line};border-radius:16px }}")
        self.label.setStyleSheet(
            f"background:transparent;color:{ink};border:0;padding:0;"
            "font-family:'Microsoft YaHei UI','Microsoft YaHei','Noto Sans SC',sans-serif;font-size:16px;font-weight:600;"
        )
        self.track.setStyleSheet(f"background:{track};border:0;border-radius:2px")
