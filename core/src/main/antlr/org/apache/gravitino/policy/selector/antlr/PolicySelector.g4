/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
grammar PolicySelector;

options { caseInsensitive = true; }

@header {
package org.apache.gravitino.policy.selector.antlr;
}

selectorExpression: expression EOF;
expression: conjunction (OR conjunction)*;
conjunction: primary (AND primary)*;
primary
    : LPAREN expression RPAREN #groupedExpression
    | predicate #predicateExpression
    | NOT primary #unsupportedNotExpression
    ;
predicate
    : HAS_TAG LPAREN STRING RPAREN #hasTagPredicate
    | HAS_TAG_VALUE LPAREN STRING COMMA STRING RPAREN #hasTagValuePredicate
    ;

OR: 'OR';
AND: 'AND';
NOT: 'NOT';
HAS_TAG: 'HAS_TAG';
HAS_TAG_VALUE: 'HAS_TAG_VALUE';
LPAREN: '(';
RPAREN: ')';
COMMA: ',';
STRING: '\'' ('\'\'' | ~'\'')+ '\'';
WORD: [a-z_] [a-z_0-9]*;
WHITESPACE: [ \t\r\n]+ -> skip;
