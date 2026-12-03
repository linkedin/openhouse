package com.linkedin.openhouse.spark.sql.catalyst.parser.extensions

import com.linkedin.openhouse.spark.sql.catalyst.parser.extensions.OpenhouseSqlExtensionsParser.QuotedIdentifierContext
import org.antlr.v4.runtime.misc.Interval
import org.antlr.v4.runtime.tree.TerminalNodeImpl
import org.antlr.v4.runtime.{BaseErrorListener, CharStream, CharStreams, CodePointCharStream, CommonToken, CommonTokenStream, IntStream, ParserRuleContext, RecognitionException, Recognizer, Token}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.parser.extensions.IcebergSqlExtensionsPostProcessor
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.{DataType, StructType}

import org.apache.iceberg.spark.ExtendedParser
import org.apache.iceberg.spark.ExtendedParser.RawOrderField

class OpenhouseSparkSqlExtensionsParser (delegate: ParserInterface) extends ParserInterface
  with ExtendedParser {
  private lazy val astBuilder = new OpenhouseSqlExtensionsAstBuilder(delegate)

  // Iceberg procedures that take a sort order (e.g. rewrite_data_files with strategy => 'sort')
  // cast the session's outermost parser to Iceberg's ExtendedParser to parse the order string.
  // This wrapper is outermost, so it must implement ExtendedParser and delegate to the underlying
  // Iceberg parser; otherwise those procedures fail with "parser is not an Iceberg ExtendedParser".
  override def parseSortOrder(sqlText: String): java.util.List[RawOrderField] = {
    delegate match {
      case extended: ExtendedParser => extended.parseSortOrder(sqlText)
      case _ =>
        throw new UnsupportedOperationException(
          "Parsing a sort order requires the Iceberg SQL extensions to be enabled")
    }
  }

  override def parsePlan(sqlText: String): LogicalPlan = {
    if (isOpenhouseCommand(sqlText)) {
      parse(sqlText) { parser => astBuilder.visit(parser.singleStatement()) }.asInstanceOf[LogicalPlan]
    } else {
      delegate.parsePlan(sqlText)
    }
  }

  override def parseExpression(sqlText: String): Expression = {
    delegate.parseExpression(sqlText)
  }

  override def parseTableIdentifier(sqlText: String): TableIdentifier = {
    delegate.parseTableIdentifier(sqlText)
  }

  override def parseFunctionIdentifier(sqlText: String): FunctionIdentifier = {
    delegate.parseFunctionIdentifier(sqlText)
  }

  override def parseMultipartIdentifier(sqlText: String): Seq[String] = {
    delegate.parseMultipartIdentifier(sqlText)
  }

  override def parseTableSchema(sqlText: String): StructType = {
    delegate.parseTableSchema(sqlText)
  }

  override def parseDataType(sqlText: String): DataType = {
    delegate.parseDataType(sqlText);
  }

  def parseRawDataType(sqlText: String): DataType = {
    delegate.parseDataType(sqlText)
  }

  private def isOpenhouseCommand(sqlText: String): Boolean = {
    import OpenhouseSqlExtensionsLexer._

    val lexer = new OpenhouseSqlExtensionsLexer(new UpperCaseCharStream(CharStreams.fromString(sqlText)))
    lexer.removeErrorListeners()
    val tokens = Iterator.continually(lexer.nextToken()).filter(_.getChannel == Token.DEFAULT_CHANNEL)
    tokens.next().getType match {
      case ALTER if tokens.next().getType == TABLE =>
        // Skip the multipart table name; inspect only the following action.
        tokens.next()
        var action = tokens.next()
        while (action.getText == ".") {
          tokens.next()
          action = tokens.next()
        }
        action.getType match {
          case UNLOCK => true
          case SET | UNSET => tokens.next().getType == POLICY
          case MODIFY => tokens.next().getType == COLUMN
          case _ => false
        }
      case GRANT | REVOKE | OPTIMIZE => true
      case SHOW => tokens.next().getType == GRANTS
      case _ => false
    }
  }

  protected def parse[T](command: String)(toResult: OpenhouseSqlExtensionsParser => T): T = {
    val lexer = new OpenhouseSqlExtensionsLexer(new UpperCaseCharStream(CharStreams.fromString(command)))
    lexer.removeErrorListeners()
    lexer.addErrorListener(OpenhouseParseErrorListener)

    val tokenStream = new CommonTokenStream(lexer)
    val parser = new OpenhouseSqlExtensionsParser(tokenStream)
    parser.addParseListener(OpenhouseSqlExtensionsPostProcessor)
    parser.removeErrorListeners()
    parser.addErrorListener(OpenhouseParseErrorListener)

    toResult(parser)
  }

  override def parseQuery(sqlText: String): LogicalPlan = {
    parsePlan(sqlText)
  }
}

/* Copied from Apache Spark's to avoid dependency on Spark Internals */
class UpperCaseCharStream(wrapped: CodePointCharStream) extends CharStream {
  override def consume(): Unit = wrapped.consume
  override def getSourceName(): String = wrapped.getSourceName
  override def index(): Int = wrapped.index
  override def mark(): Int = wrapped.mark
  override def release(marker: Int): Unit = wrapped.release(marker)
  override def seek(where: Int): Unit = wrapped.seek(where)
  override def size(): Int = wrapped.size

  override def getText(interval: Interval): String = wrapped.getText(interval)

  // scalastyle:off
  override def LA(i: Int): Int = {
    val la = wrapped.LA(i)
    if (la == 0 || la == IntStream.EOF) la
    else Character.toUpperCase(la)
  }
  // scalastyle:on
}

case object OpenhouseParseErrorListener extends BaseErrorListener {
  override def syntaxError(
    recognizer: Recognizer[_, _],
    offendingSymbol: scala.Any,
    line: Int,
    charPositionInLine: Int,
    msg: String,
    e: RecognitionException): Unit = {
      throw new OpenhouseParseException(msg, line, charPositionInLine)
  }
}

/* Extends AnalysisException to access protected constructor */
class OpenhouseParseException(
  message: String,
  line: Int,
  startPosition: Int) extends AnalysisException(message, Some(line), Some(startPosition)) {}

case object OpenhouseSqlExtensionsPostProcessor extends OpenhouseSqlExtensionsBaseListener {
  override def exitQuotedIdentifier(ctx: QuotedIdentifierContext): Unit = {
    val token = ctx.BACKQUOTED_IDENTIFIER.getSymbol().asInstanceOf[CommonToken]
    val text = token.getText
    // Match Spark: remove outer quotes and unescape doubled backticks once.
    token.setText(text.substring(1, text.length - 1).replace("``", "`"))
  }
}