// Regenerate with root -l -b -q tests/fixtures/analysis_tree/make_fixture.C
// The checked-in files let the reader tests run without ROOT.
#include <TClonesArray.h>
#include <TFile.h>
#include <TList.h>
#include <TLorentzVector.h>
#include <TMap.h>
#include <TObjString.h>
#include <TTree.h>

namespace {
void write_fixture(const char *path, bool bad_index, bool extra_tree) {
    TFile file(path, "RECREATE");
    UInt_t run = 31057, count = 0, beam_count = 2;
    ULong64_t event = (1ULL << 53) + 1;
    Int_t indices[2];
    Float_t chi2[2] = {1.25f, 5.5f};
    UInt_t ndf[2] = {1, 2};
    TClonesArray fitted_values("TLorentzVector");
    TClonesArray measured_values("TLorentzVector");
    TClonesArray beam_positions("TLorentzVector");
    auto *fitted = &fitted_values;
    auto *measured = &measured_values;
    auto *positions = &beam_positions;

    TTree tree("Test_Tree", "Analysis Tree fixture");
    tree.Branch("RunNumber", &run, "RunNumber/i");
    tree.Branch("EventNumber", &event, "EventNumber/l");
    tree.Branch("NumCombos", &count, "NumCombos/i");
    tree.Branch("NumBeam", &beam_count, "NumBeam/i");
    tree.Branch("ComboBeam__BeamIndex", indices, "ComboBeam__BeamIndex[NumCombos]/I");
    tree.Branch("ChiSq_KinFit", chi2, "ChiSq_KinFit[NumCombos]/F");
    tree.Branch("NDF_KinFit", ndf, "NDF_KinFit[NumCombos]/i");
    tree.Branch("ComboBeam__P4_KinFit", &fitted, 32000, 0);
    tree.Branch("Beam__P4_Measured", &measured, 32000, 0);
    tree.Branch("Beam__X4_Measured", &positions, 32000, 0);

    auto *misc = new TMap();
    misc->SetName("MiscInfoMap");
    misc->SetOwnerKeyValue(true, true);
    misc->Add(new TObjString("Target__CenterZ"), new TObjString("65.124"));
    tree.GetUserInfo()->Add(misc);
    auto *names = new TList();
    names->SetName("ParticleNameList");
    names->SetOwner(true);
    names->Add(new TObjString("ComboBeam"));
    names->Add(new TObjString("Target"));
    tree.GetUserInfo()->Add(names);

    for (UInt_t n : {1U, 0U, 2U}) {
        count = n;
        indices[0] = n == 1 ? 0 : 1;
        indices[1] = bad_index ? 4 : 0;
        fitted->Clear();
        measured->Clear();
        positions->Clear();
        for (UInt_t i = 0; i < count; ++i)
            new ((*fitted)[i]) TLorentzVector(0, 0, 2 + i, 5 + i);
        new ((*measured)[0]) TLorentzVector(0, 0, 4, 4);
        new ((*measured)[1]) TLorentzVector(0, 0, 7, 7);
        new ((*positions)[0]) TLorentzVector(0.1, 0.2, 64, 11);
        new ((*positions)[1]) TLorentzVector(0.3, 0.4, 65, 22);
        tree.Fill();
        ++event;
    }
    tree.Write();
    if (extra_tree) {
        TTree extra("Extra_Tree", "Second TTree");
        extra.Write();
    }
}
}

void make_fixture() {
    write_fixture("tests/fixtures/analysis_tree/analysis.root", false, false);
    write_fixture("tests/fixtures/analysis_tree/bad.root", true, true);
}
