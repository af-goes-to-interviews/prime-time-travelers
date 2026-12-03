package dev.ptt.pipeline.domain

enum Label:
  case Morning
  case Lunch
  case Afternoon
  case Evening
  case Night

  val desc: String = this.toString.toUpperCase

object Label:
  def defaultCountMap: Map[String, Long] = Label.values.map(l => l.desc -> 0L).toMap
