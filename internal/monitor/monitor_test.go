package monitor

import (
	"testing"
)

func TestParseAcompanhamentoSplitSpanDates(t *testing.T) {
	sample := `
	<div><strong>ACOMPANHAMENTO DO PROCESSO SELETIVO</strong></p>
	<p><img class="float-none" src="/pdf.png" />04<span dir="auto">/12/2026: </span><span dir="auto"><a title="CONVOCAÇÃO PARA INSPEÇÃO DE SAÚDE" href="/images/cse/avisos/ott/diversas_areas/2026/1a%20Convocacao%20para%20IS%20-%20OTT%20DIVERSAS%20AREAS%20ok.pdf">CONVOCAÇÃO PARA INSPEÇÃO DE SAÚDE</a>.</span></p>
	<p><img class="float-none" src="/pdf.png" />02<span dir="auto"><span dir="auto">/12/2026: <a href="/images/cse/avisos/ott/diversas_areas/2026/2a%20CONVOCACAO.pdf">2ª </a></span><a href="/images/cse/avisos/ott/diversas_areas/2026/2a%20CONVOCACAO.pdf">CONVOCAÇÃO PARA APRESENTAÇÃO DA DOCUMENTAÇÃO.</a><a href="/images/other.pdf"><img src="/novo.gif" /></a></span></p>
	<p><img src="/pdf.png" /><span>13/11/2026:&nbsp; </span><a href="/images/13.pdf">CONVOCAÇÃO (NEGROS).</a></p>
	<p>20/10/2026 : <a href="/images/20.pdf">PONTUAÇÃO DO TESTE PRÁTICO.</a></p>
	</div>
	`

	entries := ParseAcompanhamento(sample)
	if len(entries) != 4 {
		t.Fatalf("esperado 4 entradas, obtido %d: %+v", len(entries), entries)
	}

	if entries[0].Date != "04/12/2026" || entries[0].Title != "CONVOCAÇÃO PARA INSPEÇÃO DE SAÚDE." {
		t.Errorf("entrada 0 incorreta: %+v", entries[0])
	}
	if entries[0].Link != "https://5rm.eb.mil.br/images/cse/avisos/ott/diversas_areas/2026/1a%20Convocacao%20para%20IS%20-%20OTT%20DIVERSAS%20AREAS%20ok.pdf" {
		t.Errorf("link 0 incorreto: %s", entries[0].Link)
	}

	if entries[1].Date != "02/12/2026" || entries[1].Title != "2ª CONVOCAÇÃO PARA APRESENTAÇÃO DA DOCUMENTAÇÃO." {
		t.Errorf("entrada 1 incorreta: %+v", entries[1])
	}
	if entries[1].Link != "https://5rm.eb.mil.br/images/cse/avisos/ott/diversas_areas/2026/2a%20CONVOCACAO.pdf" {
		t.Errorf("link 1 incorreto: %s", entries[1].Link)
	}

	if entries[3].Date != "20/10/2026" || entries[3].Title != "PONTUAÇÃO DO TESTE PRÁTICO." {
		t.Errorf("entrada 3 incorreta (deveria remover ': '): %+v", entries[3])
	}
}
